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
	return &Consumer{dlq: &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: dlq, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, BatchTimeout: 10 * time.Millisecond}, handler: handler, logger: logger, counter: counter, lag: lag, publishDuration: duration, dlqTopic: dlq, brokers: brokers, topic: topic, group: group, done: make(chan struct{})}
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

	group, err := kafka.NewConsumerGroup(kafka.ConsumerGroupConfig{
		ID: c.group, Brokers: c.brokers, Topics: []string{c.topic}, Timeout: 2 * time.Second,
	})
	if err != nil {
		c.logger.Error("create consumer group", "error", err)
		return
	}
	defer func() { _ = group.Close() }()
	var wg sync.WaitGroup
	defer wg.Wait()
	limit := make(chan struct{}, 8)
	for ctx.Err() == nil {
		generation, err := group.Next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.logger.Error("join consumer group", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		for topic, assignments := range generation.Assignments {
			for _, assignment := range assignments {
				wg.Add(1)
				generation.Start(func(generationCtx context.Context) {
					defer wg.Done()
					c.consumePartition(ctx, generationCtx, generation, topic, assignment, limit)
				})
			}
		}
	}
}

func (c *Consumer) consumePartition(stopCtx, generationCtx context.Context, generation *kafka.Generation, topic string, assignment kafka.PartitionAssignment, limit chan struct{}) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: c.brokers, Topic: topic, Partition: assignment.ID,
		QueueCapacity: 1, MinBytes: 1, MaxBytes: 1e6, MaxWait: time.Second,
	})
	defer func() { _ = reader.Close() }()
	if err := reader.SetOffset(assignment.Offset); err != nil {
		c.logger.Error("set partition offset", "error", err)
		return
	}
	fetchCtx, cancelFetch := context.WithCancel(generationCtx)
	stopFetch := context.AfterFunc(stopCtx, cancelFetch)
	defer stopFetch()
	defer cancelFetch()
	for {
		msg, err := reader.FetchMessage(fetchCtx)
		if err != nil {
			if fetchCtx.Err() == nil {
				c.logger.Error("fetch command", "error", err)
			}
			return
		}
		select {
		case limit <- struct{}{}:
		case <-fetchCtx.Done():
			return
		}
		workCtx, cancelWork := context.WithCancel(c.workContext)
		stopWork := context.AfterFunc(generationCtx, cancelWork)
		ok := c.handle(workCtx, msg, func(message kafka.Message) error {
			return generation.CommitOffsets(map[string]map[int]int64{message.Topic: {message.Partition: message.Offset + 1}})
		})
		stopWork()
		cancelWork()
		<-limit
		if !ok {
			return
		}
	}
}

func (c *Consumer) handle(ctx context.Context, msg kafka.Message, commit func(kafka.Message) error) bool {
	carrier := propagation.MapCarrier{}
	for _, header := range msg.Headers {
		carrier[header.Key] = string(header.Value)
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)
	ctx, span := otel.Tracer("trip-service").Start(ctx, "consume")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.destination.name", msg.Topic))
	processCtx, cancelProcess := context.WithTimeout(ctx, 15*time.Second)
	duplicate, err := c.handler.Process(processCtx, msg.Value)
	cancelProcess()
	result := "ok"
	if duplicate {
		result = "duplicate"
	}
	if err != nil {
		if ctx.Err() != nil {
			return false
		}
		result = "dlq"
		headers := append([]kafka.Header{}, msg.Headers...)
		headers = append(headers, kafka.Header{Key: "dlq.reason", Value: []byte("processing_error")}, kafka.Header{Key: "dlq.error", Value: []byte(err.Error())}, kafka.Header{Key: "dlq.original_topic", Value: []byte(msg.Topic)}, kafka.Header{Key: "dlq.original_partition", Value: []byte(strconv.Itoa(msg.Partition))}, kafka.Header{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(msg.Offset, 10))}, kafka.Header{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))})
		started := time.Now()
		dlqCtx, cancelDLQ := context.WithTimeout(ctx, 3*time.Second)
		sendErr := c.dlq.WriteMessages(dlqCtx, kafka.Message{Key: msg.Key, Value: msg.Value, Headers: headers})
		cancelDLQ()
		c.publishDuration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", c.dlqTopic)))
		if sendErr != nil {
			c.logger.Error("write DLQ", "error", sendErr)
			return false
		}
		c.logger.Error("command sent to DLQ", "error", err, "partition", msg.Partition, "offset", msg.Offset)
	}
	if err := commit(msg); err != nil {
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
