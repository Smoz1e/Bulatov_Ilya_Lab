package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	kafka "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"

	domain "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/domain/trip"
)

type messageWriter interface {
	WriteMessages(context.Context, ...kafka.Message) error
	Close() error
}

type Publisher struct {
	writer    messageWriter
	topic     string
	published metric.Int64Counter
	duration  metric.Float64Histogram
}

func NewPublisher(brokers []string, topic string) *Publisher {
	meter := otel.Meter("trip-service")
	counter, _ := meter.Int64Counter("tripgo.events.published")
	duration, _ := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	return &Publisher{writer: &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, BatchTimeout: 10 * time.Millisecond, WriteTimeout: 3 * time.Second, ReadTimeout: 3 * time.Second}, topic: topic, published: counter, duration: duration}
}

func (p *Publisher) Publish(ctx context.Context, t domain.Trip) error {
	ctx, span := otel.Tracer("trip-service").Start(ctx, "publish")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", p.topic))
	event := struct {
		EventID    string     `json:"event_id"`
		EventType  string     `json:"event_type"`
		TripID     string     `json:"trip_id"`
		UserID     string     `json:"user_id"`
		DriverID   string     `json:"driver_id"`
		Price      int64      `json:"price"`
		StartedAt  time.Time  `json:"started_at"`
		FinishedAt *time.Time `json:"finished_at"`
		OccurredAt time.Time  `json:"occurred_at"`
	}{uuid.NewString(), "trip.completed", t.ID.String(), t.UserID.String(), t.DriverID.String(), t.Price, t.StartedAt.UTC(), t.FinishedAt, time.Now().UTC()}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	started := time.Now()
	headers := []kafka.Header{{Key: "event_type", Value: []byte(event.EventType)}, {Key: "event_id", Value: []byte(event.EventID)}, {Key: "content-type", Value: []byte("application/json")}}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for key, value := range carrier {
		headers = append(headers, kafka.Header{Key: key, Value: []byte(value)})
	}
	publishCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err = p.writer.WriteMessages(publishCtx, kafka.Message{Key: []byte(event.TripID), Value: body, Headers: headers})
	result := "ok"
	if err != nil {
		result = "error"
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", event.EventType), attribute.String("result", result)))
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", p.topic)))
	return err
}
func (p *Publisher) Close() error { return p.writer.Close() }
