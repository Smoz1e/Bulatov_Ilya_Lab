package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
)

type commandHandler interface {
	Process(context.Context, []byte) (bool, error)
}
type Consumer struct {
	reader          *kafka.Reader
	dlq             *kafka.Writer
	handler         commandHandler
	logger          *slog.Logger
	counter         metric.Int64Counter
	publishDuration metric.Float64Histogram
	dlqTopic        string
	lag             metric.Int64Gauge
	brokers         []string
	topic           string
	group           string
	stop            context.CancelFunc
	workContext     context.Context
	stopWork        context.CancelFunc
	done            chan struct{}
}

func NewConsumer(brokers []string, topic, dlq, group string, handler commandHandler, logger *slog.Logger) *Consumer {
	counter, _ := otel.Meter("trip-service").Int64Counter("tripgo.commands.consumed")
	lag, _ := otel.Meter("trip-service").Int64Gauge("tripgo.consumer.lag")
	duration, _ := otel.Meter("trip-service").Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	return &Consumer{reader: kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: group, CommitInterval: 0, MinBytes: 1, MaxBytes: 1e6, MaxWait: time.Second}), dlq: &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: dlq, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, BatchTimeout: 10 * time.Millisecond}, handler: handler, logger: logger, counter: counter, lag: lag, publishDuration: duration, dlqTopic: dlq, brokers: brokers, topic: topic, group: group, done: make(chan struct{})}
}

func (c *Consumer) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	c.stop = cancel
	c.workContext, c.stopWork = context.WithCancel(context.Background())
	go c.run(ctx)
}

func (c *Consumer) run(ctx context.Context) {
	defer close(c.done)
	defer func() { _ = c.dlq.Close() }()
	lagDone := make(chan struct{})
	go func() { defer close(lagDone); c.watchLag(ctx) }()
	defer func() { <-lagDone }()
	for ctx.Err() == nil {
		c.consume(ctx)
		_ = c.reader.Close()
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
		c.reader = kafka.NewReader(kafka.ReaderConfig{Brokers: c.brokers, Topic: c.topic, GroupID: c.group, CommitInterval: 0, MinBytes: 1, MaxBytes: 1e6, MaxWait: time.Second})
	}
}

func (c *Consumer) consume(ctx context.Context) {
	session, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := map[int]chan kafka.Message{}
	var wg sync.WaitGroup
	defer func() {
		for _, ch := range workers {
			close(ch)
		}
		wg.Wait()
	}()
	limit := make(chan struct{}, 8)
	for {
		msg, err := c.reader.FetchMessage(session)
		if err != nil {
			if session.Err() != nil {
				return
			}
			c.logger.Error("fetch command", "error", err)
			continue
		}
		ch := workers[msg.Partition]
		if ch == nil {
			ch = make(chan kafka.Message, 1)
			workers[msg.Partition] = ch
			wg.Add(1)
			go func() {
				defer wg.Done()
				for m := range ch {
					limit <- struct{}{}
					ok := c.handle(m)
					<-limit
					if !ok {
						cancel()
						for range ch {
						}
						return
					}
				}
			}()
		}
		select {
		case ch <- msg:
		case <-session.Done():
			return
		}
	}
}

func (c *Consumer) handle(msg kafka.Message) bool {
	ctx, cancel := context.WithTimeout(c.workContext, 15*time.Second)
	defer cancel()
	carrier := propagation.MapCarrier{}
	for _, header := range msg.Headers {
		carrier[header.Key] = string(header.Value)
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)
	ctx, span := otel.Tracer("trip-service").Start(ctx, "consume")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", msg.Topic))
	duplicate, err := c.handler.Process(ctx, msg.Value)
	result := "ok"
	if duplicate {
		result = "duplicate"
	}
	if err != nil {
		result = "dlq"
		headers := append([]kafka.Header{}, msg.Headers...)
		headers = append(headers, kafka.Header{Key: "dlq.reason", Value: []byte("processing_error")}, kafka.Header{Key: "dlq.error", Value: []byte(err.Error())}, kafka.Header{Key: "dlq.original_topic", Value: []byte(msg.Topic)}, kafka.Header{Key: "dlq.original_partition", Value: []byte(strconv.Itoa(msg.Partition))}, kafka.Header{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(msg.Offset, 10))}, kafka.Header{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))})
		started := time.Now()
		sendErr := c.dlq.WriteMessages(ctx, kafka.Message{Key: msg.Key, Value: msg.Value, Headers: headers})
		c.publishDuration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", c.dlqTopic)))
		if sendErr != nil {
			c.logger.Error("write DLQ", "error", sendErr)
			return false
		}
		c.logger.Error("command sent to DLQ", "error", err, "partition", msg.Partition, "offset", msg.Offset)
	}
	if err := c.reader.CommitMessages(ctx, msg); err != nil {
		c.logger.Error("commit command offset", "error", err)
		return false
	}
	c.counter.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return true
}

func (c *Consumer) Stop(ctx context.Context) error {
	if c.stop == nil {
		return nil
	}
	c.stop()
	select {
	case <-c.done:
		c.stopWork()
		return nil
	case <-ctx.Done():
		c.stopWork()
		return fmt.Errorf("stop consumer: %w", ctx.Err())
	}
}
