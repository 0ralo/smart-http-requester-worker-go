package db

import (
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/google/uuid"
)

func TestClaimRace(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires a disposable PostgreSQL database with API migrations")
	}
	conn, err := ConnectDB(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx := t.Context()
	var id uuid.UUID
	err = conn.Get(&id, `INSERT INTO tasks(url, max_attempts) VALUES ('https://example.org/', 2) RETURNING id`)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Exec("DELETE FROM tasks WHERE id=$1", id)

	const count = 10
	type result struct {
		task Task
		err  error
	}
	start := make(chan struct{})
	results := make(chan result, count)
	for range count {
		go func() {
			<-start
			task, err := ClaimTask(ctx, conn, id, 0)
			results <- result{task, err}
		}()
	}
	close(start)
	var first Task
	wins := 0
	for range count {
		r := <-results
		if r.err == nil {
			wins++
			first = r.task
		} else if !errors.Is(r.err, sql.ErrNoRows) {
			t.Error(r.err)
		}
	}
	if wins != 1 || first.AttemptCount != 1 || first.Body != nil || first.Headers != nil {
		t.Fatalf("wins=%d, first=%+v", wins, first)
	}
	status, err := FailAttempt(ctx, conn, first, true, "temporary")
	if err != nil || status != "pending" {
		t.Fatalf("status=%s err=%v", status, err)
	}
	if _, err = ClaimTask(ctx, conn, id, 0); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("stale claim: %v", err)
	}
	second, err := ClaimTask(ctx, conn, id, 1)
	if err != nil || second.AttemptCount != 2 {
		t.Fatalf("attempt=%d err=%v", second.AttemptCount, err)
	}
	if err = CompleteTask(ctx, conn, first, "stale"); !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("stale completion: %v", err)
	}
	if _, err = FailAttempt(ctx, conn, first, false, "stale"); !errors.Is(err, ErrOwnershipLost) {
		t.Fatalf("stale failure: %v", err)
	}
	status, err = FailAttempt(ctx, conn, second, true, "limit")
	if err != nil || status != "failed" {
		t.Fatalf("status=%s err=%v", status, err)
	}
	if _, err = ClaimTask(ctx, conn, id, 2); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("claim beyond limit: %v", err)
	}
}

func TestClaimTimeAcrossSessions(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires a disposable PostgreSQL database")
	}
	conn, err := ConnectDB(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetMaxOpenConns(1)
	var id uuid.UUID
	if err = conn.Get(&id, "INSERT INTO tasks(url) VALUES ('https://example.org/') RETURNING id"); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec("DELETE FROM tasks WHERE id=$1", id)
	if _, err = conn.Exec("SET TIME ZONE 'America/New_York'"); err != nil {
		t.Fatal(err)
	}
	if _, err = ClaimTask(t.Context(), conn, id, 0); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec("SET TIME ZONE 'Asia/Tokyo'"); err != nil {
		t.Fatal(err)
	}
	state, err := GetState(t.Context(), conn, id)
	if err != nil || state.Expired {
		t.Fatalf("fresh claim marked expired: %+v %v", state, err)
	}
	if _, err = conn.Exec("UPDATE tasks SET updated_at=updated_at-interval '2 minutes' WHERE id=$1", id); err != nil {
		t.Fatal(err)
	}
	state, err = GetState(t.Context(), conn, id)
	if err != nil || !state.Expired {
		t.Fatalf("old claim still active: %+v %v", state, err)
	}
}
