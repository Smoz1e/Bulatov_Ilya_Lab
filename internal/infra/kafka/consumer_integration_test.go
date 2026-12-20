//go:build integration

package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	kafka "github.com/segmentio/kafka-go"
)

type commandHandlerFunc func(context.Context, []byte) (bool, error)

func (f commandHandlerFunc) Process(ctx context.Context, data []byte) (bool, error) {
	return f(ctx, data)
}

func newTestConsumer(t *testing.T, handler commandHandler) (context.Context, *kafka.Writer, string, string, *kafka.Client) {
	t.Helper()
	address := os.Getenv("BROKER_BROKERS")
	if address == "" {
		t.Skip("BROKER_BROKERS is not set")
	}
	brokers := strings.Split(address, ",")
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	t.Cleanup(cancel)
	topic := "lab4-review-" + uuid.NewString()
	dlq := topic + ".dlq"
	group := "test-" + uuid.NewString()
	client := &kafka.Client{Addr: kafka.TCP(brokers...)}
	created, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{{Topic: topic, NumPartitions: 2, ReplicationFactor: 1}, {Topic: dlq, NumPartitions: 1, ReplicationFactor: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, topicErr := range created.Errors {
		if topicErr != nil {
			t.Fatal(topicErr)
		}
	}
	t.Cleanup(func() {
		_, _ = client.DeleteTopics(context.Background(), &kafka.DeleteTopicsRequest{Topics: []string{topic, dlq}})
	})
	consumer := NewConsumer(brokers, topic, dlq, group, handler, slog.New(slog.NewTextHandler(io.Discard, nil)))
	consumer.Start()
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := consumer.Stop(stop); err != nil {
			t.Error(err)
		}
	})
	writer := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, Balancer: kafka.BalancerFunc(func(m kafka.Message, _ ...int) int { return m.Partition }), RequiredAcks: kafka.RequireAll}
	t.Cleanup(func() { _ = writer.Close() })
	return ctx, writer, topic, group, client
}

func TestPartitionDoesNotBlockOtherPartitions(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	other := make(chan struct{})
	ordered := make(chan string, 2)
	handler := commandHandlerFunc(func(ctx context.Context, data []byte) (bool, error) {
		switch string(data) {
		case "blocked":
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return false, ctx.Err()
			}
		case "other":
			close(other)
		case "second", "third":
			ordered <- string(data)
		}
		return false, nil
	})
	ctx, writer, _, _, _ := newTestConsumer(t, handler)
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	if err := writer.WriteMessages(ctx, kafka.Message{Partition: 0, Value: []byte("blocked")}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first message not started")
	}
	if err := writer.WriteMessages(ctx, kafka.Message{Partition: 0, Value: []byte("second")}, kafka.Message{Partition: 0, Value: []byte("third")}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if err := writer.WriteMessages(ctx, kafka.Message{Partition: 1, Value: []byte("other")}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-other:
	case <-time.After(4 * time.Second):
		t.Fatal("other partition blocked")
	}
	close(release)
	released = true
	for _, want := range []string{"second", "third"} {
		select {
		case got := <-ordered:
			if got != want {
				t.Fatalf("got %s, want %s", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("message %s was not processed", want)
		}
	}
}

func TestTimedOutCommandIsSentToDLQAndNextCommandProcessed(t *testing.T) {
	next := make(chan struct{})
	handler := commandHandlerFunc(func(ctx context.Context, data []byte) (bool, error) {
		if string(data) == "timeout" {
			<-ctx.Done()
			return false, ctx.Err()
		}
		close(next)
		return false, nil
	})
	ctx, writer, topic, group, client := newTestConsumer(t, handler)
	if err := writer.WriteMessages(ctx, kafka.Message{Partition: 0, Value: []byte("timeout")}, kafka.Message{Partition: 0, Value: []byte("next")}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-next:
	case <-ctx.Done():
		t.Fatal("next command blocked after timeout")
	}
	for {
		offsets, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: group, Topics: map[string][]int{topic: {0}}})
		if err == nil && offsets.Error == nil && len(offsets.Topics[topic]) == 1 && offsets.Topics[topic][0].CommittedOffset >= 2 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("offset not committed")
		case <-time.After(100 * time.Millisecond):
		}
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: strings.Split(os.Getenv("BROKER_BROKERS"), ","), Topic: topic + ".dlq", Partition: 0})
	defer reader.Close()
	msg, err := reader.ReadMessage(ctx)
	if err != nil || string(msg.Value) != "timeout" {
		t.Fatalf("DLQ message=%s error=%v", msg.Value, err)
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatal(ctx.Err())
	}
}
