package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
)

const queryTimeout = 5 * time.Second

var ErrOwnershipLost = errors.New("task no longer belongs to this attempt")

type Headers map[string]string

func (h *Headers) Scan(src any) error {
	if src == nil {
		*h = nil
		return nil
	}
	raw, ok := src.([]byte)
	if !ok {
		return fmt.Errorf("unexpected JSONB type %T", src)
	}
	return json.Unmarshal(raw, h)
}

type Task struct {
	ID           uuid.UUID `db:"id"`
	URL          string    `db:"url"`
	Method       string    `db:"method"`
	Headers      Headers   `db:"headers"`
	Body         *string   `db:"body"`
	AttemptCount int       `db:"attempt_count"`
}

type State struct {
	MaxAttempts  int    `db:"max_attempts"`
	Status       string `db:"status"`
	AttemptCount int    `db:"attempt_count"`
	Method       string `db:"method"`
	Reason       string `db:"reason"`
	Expired      bool   `db:"expired"`
}

func ConnectDB(url string) (*sqlx.DB, error) {
	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
	defer cancel()
	return sqlx.ConnectContext(ctx, "postgres", url)
}

func ClaimTask(ctx context.Context, conn *sqlx.DB, id uuid.UUID, expected int) (Task, error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()

	var task Task
	err := conn.GetContext(ctx, &task, `
        UPDATE tasks
        SET status = 'running', attempt_count = attempt_count + 1,
            updated_at = timezone('UTC', NOW()), result = NULL
        WHERE id = $1 AND status = 'pending'
          AND attempt_count = $2 AND attempt_count < max_attempts
        RETURNING id, url, method, headers, body, attempt_count`, id, expected)
	return task, err
}

func GetState(ctx context.Context, conn *sqlx.DB, id uuid.UUID) (State, error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()

	var state State
	err := conn.GetContext(ctx, &state, `
        SELECT status, attempt_count, max_attempts, method, COALESCE(result->>'error', '') AS reason,
               (updated_at IS NULL OR updated_at < timezone('UTC', NOW()) - INTERVAL '60 seconds') AS expired
        FROM tasks WHERE id = $1`, id)
	return state, err
}

func CompleteTask(ctx context.Context, conn *sqlx.DB, task Task, result string) error {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()

	res, err := conn.ExecContext(ctx, `
        UPDATE tasks
        SET status = 'done', updated_at = timezone('UTC', NOW()),
            result = jsonb_build_object('result', $3::text)
        WHERE id = $1 AND status = 'running' AND attempt_count = $2`,
		task.ID, task.AttemptCount, result)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrOwnershipLost
	}
	return nil
}

func FailAttempt(ctx context.Context, conn *sqlx.DB, task Task, retryable bool, reason string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()

	var status string
	err := conn.GetContext(ctx, &status, `
        UPDATE tasks
        SET status = CASE WHEN $3::boolean AND attempt_count < max_attempts
                          THEN 'pending' ELSE 'failed' END,
            updated_at = timezone('UTC', NOW()), result = jsonb_build_object('error', $4::text)
        WHERE id = $1 AND status = 'running' AND attempt_count = $2
        RETURNING status`, task.ID, task.AttemptCount, retryable, reason)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrOwnershipLost
	}
	return status, err
}

func FailExhausted(ctx context.Context, conn *sqlx.DB, id uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	var changed uuid.UUID
	return conn.GetContext(ctx, &changed, `
		UPDATE tasks
		SET status = 'failed', updated_at = timezone('UTC', NOW()),
		    result = jsonb_build_object('error', 'attempt limit reached')
		WHERE id = $1 AND status = 'pending' AND attempt_count >= max_attempts
		RETURNING id`, id)
}
