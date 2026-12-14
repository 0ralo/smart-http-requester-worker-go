package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	amqp "github.com/rabbitmq/amqp091-go"
	"oralo.website/m/config"
	"oralo.website/m/db"
	"oralo.website/m/rmq"
)

const (
	maxWorkers       = 5
	requestTimeout   = 30 * time.Second
	maxResponseBytes = 4 << 20 // 4 MiB
)

type worker struct {
	conn   *sqlx.DB
	broker *rmq.Connection
	client *http.Client
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Printf("worker stopped: %v", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	cfg := config.LoadConfig()
	conn, err := db.ConnectDB(cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connect PostgreSQL: %w", err)
	}
	defer conn.Close()

	broker, err := rmq.ConnectRMQ(cfg.RMQUrl, cfg.RMQQueue, cfg.RMQConsumer, maxWorkers)
	if err != nil {
		return fmt.Errorf("connect RabbitMQ: %w", err)
	}
	defer broker.Close()
	w := worker{conn: conn, broker: broker, client: newHTTPClient()}
	defer w.client.CloseIdleConnections()
	log.Printf("listening on %s, concurrency=%d", cfg.RMQQueue, maxWorkers)
	return w.consume(ctx)
}

type completion struct {
	delivery amqp.Delivery
	err      error
}

func (w *worker) consume(stop context.Context) error {
	input := w.broker.Msgs
	finished := make(chan completion, maxWorkers)
	active := 0
	var shutdownErr error
	stopping := stop.Done()
	var deadline <-chan time.Time

	for input != nil || active > 0 {
		select {
		case <-stopping:
			log.Printf("stopping, waiting for %d handlers", active)
			stopping, input = nil, nil
			deadline = time.After(50 * time.Second)
		case <-deadline:
			return errors.New("shutdown timed out")
		case d, ok := <-input:
			if !ok {
				input = nil
				shutdownErr = errors.New("RabbitMQ delivery channel closed")
				deadline = time.After(50 * time.Second)
				continue
			}
			if stop.Err() != nil {
				input = nil
				continue
			}
			active++
			go func(d amqp.Delivery) {
				ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
				defer cancel()
				err := w.processMessage(ctx, d)
				if err != nil {
					time.Sleep(time.Second) // не возвращаем ту же доставку в горячем цикле
				}
				finished <- completion{d, err}
			}(d)
		case result := <-finished:
			active--
			var err error
			if result.err == nil {
				err = result.delivery.Ack(false)
			} else {
				log.Printf("delivery %d: %v", result.delivery.DeliveryTag, result.err)
				err = result.delivery.Nack(false, true)
			}
			if err != nil {
				input = nil
				shutdownErr = fmt.Errorf("ack/nack: %w", err)
				deadline = time.After(50 * time.Second)
			}
		}
	}
	return shutdownErr
}

func (w *worker) processMessage(ctx context.Context, d amqp.Delivery) error {
	var msg rmq.Message
	if err := json.Unmarshal(d.Body, &msg); err != nil || msg.TaskID == uuid.Nil ||
		msg.ExpectedCount < 0 || msg.ExpectedCount > 20 {
		return w.broker.Failed(ctx, uuid.Nil, 0, "invalid task message")
	}
	if msg.ExpectedCount == 0 && d.Headers["x-death"] != nil {
		return w.broker.Failed(ctx, msg.TaskID, 0, "legacy retry missing expected_count")
	}

	for delay := 50 * time.Millisecond; ; delay *= 2 {
		task, err := db.ClaimTask(ctx, w.conn, msg.TaskID, msg.ExpectedCount)
		if err == nil {
			return w.execute(ctx, task)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("claim %s: %w", msg.TaskID, err)
		}

		s, err := db.GetState(ctx, w.conn, msg.TaskID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		ready := s.Status == "pending" && s.AttemptCount == msg.ExpectedCount && s.AttemptCount < s.MaxAttempts
		if ready {
			continue
		}
		if err == nil && s.Status != "BEFORE RMQ" {
			return w.handleMiss(ctx, msg, s, d.Redelivered)
		}
		if delay > 3200*time.Millisecond {
			return w.broker.Failed(ctx, msg.TaskID, msg.ExpectedCount, "task not ready after waiting for API")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (w *worker) execute(ctx context.Context, task db.Task) error {
	log.Printf("task=%s attempt=%d", task.ID, task.AttemptCount)
	response := performRequest(ctx, w.client, task)
	if response.failure != "" {
		return w.fail(ctx, task, response.failure, response.retryable)
	}

	err := db.CompleteTask(ctx, w.conn, task, response.body)
	if errors.Is(err, db.ErrOwnershipLost) {
		return nil // результат старой попытки уже не нужен
	}
	return err
}

func (w *worker) fail(ctx context.Context, task db.Task, reason string, retryable bool) error {
	idempotent := task.Method == "GET" || task.Method == "PUT" || task.Method == "DELETE"
	status, err := db.FailAttempt(ctx, w.conn, task, retryable && idempotent, reason)
	if errors.Is(err, db.ErrOwnershipLost) {
		return nil
	}
	if err != nil {
		return err
	}
	return w.sendOutcome(ctx, task.ID, task.AttemptCount, status, reason)
}

func (w *worker) sendOutcome(ctx context.Context, id uuid.UUID, attempt int, status, reason string) error {
	if status == "pending" {
		return w.broker.Retry(ctx, id, attempt)
	}
	return w.broker.Failed(ctx, id, attempt, reason)
}

func (w *worker) handleMiss(ctx context.Context, msg rmq.Message, s db.State, redelivered bool) error {
	switch s.Status {
	case "done", "canceled", "cancelled":
		return nil
	case "pending":
		if s.AttemptCount >= s.MaxAttempts {
			if err := db.FailExhausted(ctx, w.conn, msg.TaskID); err != nil {
				return err
			}
			return w.broker.Failed(ctx, msg.TaskID, s.AttemptCount, "attempt limit reached")
		}
	case "running", "failed":
		if redelivered && s.Status == "failed" && s.AttemptCount == 0 {
			return w.broker.Failed(ctx, msg.TaskID, 0, s.Reason)
		}
	default:
		return w.broker.Failed(ctx, msg.TaskID, s.AttemptCount, "unknown task status")
	}
	if s.AttemptCount < msg.ExpectedCount {
		return w.broker.Failed(ctx, msg.TaskID, s.AttemptCount, "unexpected future attempt")
	}
	if !redelivered || s.AttemptCount != msg.ExpectedCount+1 {
		return nil // дубль или устаревший номер попытки
	}

	if s.Status != "running" {
		// БД уже обновили, но публикация повтора или ACK могли оборваться.
		return w.sendOutcome(ctx, msg.TaskID, s.AttemptCount, s.Status, s.Reason)
	}
	if !s.Expired {
		return errors.New("previous attempt is still running")
	}
	task := db.Task{ID: msg.TaskID, AttemptCount: s.AttemptCount, Method: s.Method}
	return w.fail(ctx, task, "previous attempt expired, HTTP outcome unknown", true)
}

type outcome struct {
	body      string
	failure   string
	retryable bool
}

func performRequest(ctx context.Context, client *http.Client, task db.Task) outcome {
	switch task.Method {
	case "GET", "POST", "PUT", "PATCH", "DELETE":
	default:
		return outcome{failure: "unsupported HTTP method"}
	}

	var body io.Reader
	if task.Body != nil {
		body = strings.NewReader(*task.Body)
	}
	req, err := http.NewRequestWithContext(ctx, task.Method, task.URL, body)
	if err != nil || (req.URL.Scheme != "https" && req.URL.Scheme != "http") || req.URL.Hostname() == "" {
		return outcome{failure: "invalid URL"}
	}
	for k, v := range task.Headers {
		req.Header.Set(k, v)
	}

	resp, err := client.Do(req)
	if err != nil {
		if errors.Is(err, errBlockedAddress) {
			return outcome{failure: "destination not allowed"}
		}
		return outcome{failure: "HTTP request failed", retryable: true}
	}
	defer resp.Body.Close()

	code := resp.StatusCode
	if code < 200 || code >= 300 {
		return outcome{
			failure:   fmt.Sprintf("HTTP %d", code),
			retryable: code == 408 || code == 429 || code >= 500,
		}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return outcome{failure: "cannot read response", retryable: true}
	}
	if len(data) > maxResponseBytes {
		return outcome{failure: "response exceeds 4 MiB"}
	}
	text := string(data)
	if !utf8.ValidString(text) || strings.ContainsRune(text, 0) {
		return outcome{failure: "response cannot be stored as PostgreSQL text"}
	}
	return outcome{body: text}
}

var errBlockedAddress = errors.New("destination not allowed")

func newHTTPClient() *http.Client {
	// Проверяем адрес сокета после разрешения имени, сохраняя исходный Host и TLS SNI.
	shared := netip.MustParsePrefix("100.64.0.0/10")
	dialer := &net.Dialer{Timeout: 10 * time.Second, Control: func(_, addr string, _ syscall.RawConn) error {
		dst, err := netip.ParseAddrPort(addr)
		if err != nil {
			return errBlockedAddress
		}
		ip := dst.Addr().Unmap()
		if !ip.IsGlobalUnicast() || ip.IsPrivate() || shared.Contains(ip) {
			return errBlockedAddress
		}
		return nil
	}}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = dialer.DialContext
	return &http.Client{
		Timeout:       requestTimeout,
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}
