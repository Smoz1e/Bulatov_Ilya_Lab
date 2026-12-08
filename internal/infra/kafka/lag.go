package kafka

import (
	"context"
	"time"

	kafka "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/metric"
)

func (c *Consumer) watchLag(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		c.updateLag(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Consumer) updateLag(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	client := &kafka.Client{Addr: kafka.TCP(c.brokers...)}
	metadata, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{c.topic}})
	if err != nil {
		return
	}
	var ids []int
	var requests []kafka.OffsetRequest
	for _, topic := range metadata.Topics {
		if topic.Name != c.topic || topic.Error != nil {
			continue
		}
		for _, partition := range topic.Partitions {
			ids = append(ids, partition.ID)
			requests = append(requests, kafka.LastOffsetOf(partition.ID), kafka.FirstOffsetOf(partition.ID))
		}
	}
	if len(ids) == 0 {
		return
	}
	committed, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: c.group, Topics: map[string][]int{c.topic: ids}})
	if err != nil || committed.Error != nil {
		return
	}
	ends, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{c.topic: requests}})
	if err != nil {
		return
	}
	offsets := map[int]int64{}
	for _, part := range committed.Topics[c.topic] {
		if part.Error != nil {
			return
		}
		offsets[part.Partition] = part.CommittedOffset
	}
	var lag int64
	for _, part := range ends.Topics[c.topic] {
		if part.Error != nil {
			return
		}
		offset := offsets[part.Partition]
		if offset < 0 {
			offset = part.FirstOffset
		}
		if part.LastOffset > offset {
			lag += part.LastOffset - offset
		}
	}
	c.lag.Record(ctx, lag, metric.WithAttributes())
}
