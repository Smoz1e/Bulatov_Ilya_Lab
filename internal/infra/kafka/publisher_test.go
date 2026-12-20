package kafka

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	kafka "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"

	domain "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/domain/trip"
)

type writerStub struct{ msg kafka.Message }

func (w *writerStub) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	w.msg = msgs[0]
	return nil
}
func (*writerStub) Close() error { return nil }
func TestCompletedEvent(t *testing.T) {
	w := &writerStub{}
	meter := otel.Meter("test")
	count, _ := meter.Int64Counter("test.count")
	duration, _ := meter.Float64Histogram("test.duration")
	publisher := &Publisher{writer: w, topic: "trip.events.v1", published: count, duration: duration}
	now := time.Now().UTC()
	trip := domain.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 17, StartedAt: now, FinishedAt: &now}
	if err := publisher.Publish(context.Background(), trip); err != nil {
		t.Fatal(err)
	}
	var event map[string]any
	if err := json.Unmarshal(w.msg.Value, &event); err != nil {
		t.Fatal(err)
	}
	headers := map[string]string{}
	for _, h := range w.msg.Headers {
		headers[h.Key] = string(h.Value)
	}
	if string(w.msg.Key) != trip.ID.String() || event["event_type"] != "trip.completed" || event["event_id"] != headers["event_id"] || headers["event_type"] != "trip.completed" || headers["content-type"] != "application/json" {
		t.Fatalf("event=%v headers=%v", event, headers)
	}
}

type blockingWriter struct{}

func (*blockingWriter) WriteMessages(ctx context.Context, _ ...kafka.Message) error {
	<-ctx.Done()
	return ctx.Err()
}

func (*blockingWriter) Close() error { return nil }

func TestPublishStopsWaitingForUnavailableBroker(t *testing.T) {
	publisher := NewPublisher([]string{"localhost:9092"}, "events")
	publisher.writer = &blockingWriter{}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	started := time.Now()
	err := publisher.Publish(ctx, domain.Trip{ID: uuid.New()})
	if err == nil {
		t.Fatal("expected publish failure")
	}
	if elapsed := time.Since(started); elapsed >= 5*time.Second {
		t.Fatalf("publish took %s", elapsed)
	}
}
