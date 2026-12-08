//go:build integration

package tripcommands_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	kafka "github.com/segmentio/kafka-go"

	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/consumer/tripcommands"
	broker "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/infra/kafka"
	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/infra/postgres/transaction"
	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/infra/telemetry"
	repository "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/repository/trip"
	create "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/usecase/trip/create"
)

func TestKafkaCommandCreatesOneTrip(t *testing.T) {
	dbURL, brokerURL := os.Getenv("DATABASE_URL"), os.Getenv("BROKER_BROKERS")
	if dbURL == "" || brokerURL == "" {
		t.Skip("DATABASE_URL and BROKER_BROKERS required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	metrics, err := telemetry.NewMetrics()
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	repo := repository.New(pool, 3*time.Second)
	tx := transaction.New(pool)
	creator := create.New(repo, repo, tx, metrics, logger, time.Now)
	handler := tripcommands.New(tx, broker.NewInbox(pool), creator)
	brokers := strings.Split(brokerURL, ",")
	topic := "lab4-test-" + uuid.NewString()
	dlq := topic + ".dlq"
	admin := &kafka.Client{Addr: kafka.TCP(brokers...)}
	created, err := admin.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}, {Topic: dlq, NumPartitions: 1, ReplicationFactor: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range created.Errors {
		if err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		_, _ = admin.DeleteTopics(context.Background(), &kafka.DeleteTopicsRequest{Topics: []string{topic, dlq}})
	}()
	group := "lab4-test-" + uuid.NewString()
	consumer := broker.NewConsumer(brokers, topic, dlq, group, handler, logger)
	consumer.Start()
	defer func() {
		stopCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := consumer.Stop(stopCtx); err != nil {
			t.Error(err)
		}
	}()
	driver, command := uuid.New(), uuid.New()
	defer func() { _, _ = pool.Exec(context.Background(), "DELETE FROM trips WHERE driver_id=$1", driver) }()
	data := []byte(fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":1,"longitude":2},"end_point":{"latitude":3,"longitude":4},"price":100,"issued_at":"2026-01-01T00:00:00Z"}`, command, uuid.New(), driver))
	writer := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer writer.Close()
	invalid := []byte("not valid JSON")
	if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(driver.String()), Value: invalid}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(driver.String()), Value: data}); err != nil {
			t.Fatal(err)
		}
	}
	for {
		var count int
		err = pool.QueryRow(ctx, "SELECT count(*) FROM processed_commands WHERE command_id=$1", command).Scan(&count)
		if err == nil && count == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("command not processed: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	for {
		offsets, fetchErr := admin.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: group, Topics: map[string][]int{topic: {0}}})
		if fetchErr == nil && offsets.Error == nil && len(offsets.Topics[topic]) == 1 && offsets.Topics[topic][0].CommittedOffset >= 3 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("duplicate offset not committed")
		case <-time.After(100 * time.Millisecond):
		}
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id=$1", driver).Scan(&count); err != nil || count != 1 {
		t.Fatalf("trips=%d err=%v", count, err)
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: dlq, GroupID: "lab4-dlq-" + uuid.NewString(), StartOffset: kafka.FirstOffset})
	defer reader.Close()
	message, err := reader.ReadMessage(ctx)
	if err != nil || string(message.Value) != string(invalid) {
		t.Fatalf("DLQ message=%s err=%v", message.Value, err)
	}
	headers := map[string]string{}
	for _, header := range message.Headers {
		headers[header.Key] = string(header.Value)
	}
	checkDLQHeaders(t, headers)
}

func checkDLQHeaders(t *testing.T, headers map[string]string) {
	t.Helper()
	for _, key := range []string{"dlq.reason", "dlq.error", "dlq.original_topic", "dlq.original_partition", "dlq.original_offset", "dlq.occurred_at"} {
		if headers[key] == "" {
			t.Errorf("missing DLQ header %s", key)
		}
	}
}
