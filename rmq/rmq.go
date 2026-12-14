package rmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

const dlx = "tasks.dlx"

var retryQueues = [...]string{
	"tasks.retry.1s", "tasks.retry.2s", "tasks.retry.4s", "tasks.retry.8s",
	"tasks.retry.16s", "tasks.retry.32s", "tasks.retry.64s",
}

type Message struct {
	TaskID        uuid.UUID `json:"task_id"`
	ExpectedCount int       `json:"expected_count,omitempty"`
}

type Connection struct {
	conn *amqp.Connection
	Msgs <-chan amqp.Delivery
}

func ConnectRMQ(url, queue, consumer string, prefetch int) (*Connection, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}
	msgs, err := subscribe(conn, queue, consumer, prefetch)
	if err != nil {
		conn.Close()
		return nil, err
	}
	return &Connection{conn: conn, Msgs: msgs}, nil
}

func subscribe(conn *amqp.Connection, queue, consumer string, prefetch int) (<-chan amqp.Delivery, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	// Основная очередь и TTL-очереди уже объявлены API. В исходном API нет привязки failed.
	if _, err := ch.QueueDeclare("tasks.dlq", true, false, false, false, nil); err != nil {
		return nil, err
	}
	if err := ch.QueueBind("tasks.dlq", "failed", dlx, false, nil); err != nil {
		return nil, err
	}
	if err := ch.Qos(prefetch, 0, false); err != nil {
		return nil, err
	}
	return ch.Consume(queue, consumer, false, false, false, false, nil) // autoAck=false
}

func (c *Connection) Close() error {
	return c.conn.CloseDeadline(time.Now().Add(5 * time.Second))
}

func retryKey(attempt int) (string, error) {
	if attempt < 1 {
		return "", errors.New("attempt must be positive")
	}
	return retryQueues[min(attempt-1, len(retryQueues)-1)], nil
}

func (c *Connection) Retry(ctx context.Context, id uuid.UUID, attempt int) error {
	key, err := retryKey(attempt)
	if err != nil {
		return err
	}
	return c.publish(ctx, key, Message{TaskID: id, ExpectedCount: attempt})
}

func (c *Connection) Failed(ctx context.Context, id uuid.UUID, attempt int, reason string) error {
	return c.publish(ctx, "failed", map[string]any{
		"task_id": id, "attempts": attempt, "error": reason,
	})
}

func (c *Connection) publish(ctx context.Context, key string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	ch, err := c.conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if err := ch.Confirm(false); err != nil {
		return err
	}
	returned := ch.NotifyReturn(make(chan amqp.Return, 1))
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx, dlx, key, true, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
	if err != nil {
		return err
	}
	ok, err := confirm.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("broker did not confirm publication")
	}
	select {
	case msg, open := <-returned:
		if !open {
			return errors.New("publication channel closed")
		}
		return fmt.Errorf("unroutable message to %s: %s", key, msg.ReplyText)
	default:
		return nil
	}
}
