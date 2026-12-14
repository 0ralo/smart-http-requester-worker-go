package rmq

import (
	"os"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRetryKey(t *testing.T) {
	if _, err := retryKey(0); err == nil {
		t.Fatal("zero is not a valid attempt")
	}
	for attempt, want := range map[int]string{1: "tasks.retry.1s", 2: "tasks.retry.2s", 7: "tasks.retry.64s", 8: "tasks.retry.64s", 20: "tasks.retry.64s"} {
		if got, err := retryKey(attempt); err != nil || got != want {
			t.Errorf("attempt %d: got %s, %v", attempt, got, err)
		}
	}
}

func TestNoRouteIsAnError(t *testing.T) {
	url := os.Getenv("TEST_RMQ_URL")
	if url == "" {
		t.Skip("requires a disposable RabbitMQ vhost with API topology")
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	c := &Connection{conn: conn}
	if err := c.publish(t.Context(), "test.unbound", Message{}); err == nil {
		t.Fatal("unroutable message reported as confirmed")
	}
}
