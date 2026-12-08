package kafka

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestStopCancelsActiveWorkAfterTimeout(t *testing.T) {
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()
	consumer := &Consumer{stop: func() {}, stopWork: cancelWork, done: make(chan struct{})}
	exited := make(chan struct{})
	go func() { <-workCtx.Done(); close(exited) }()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := consumer.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop error: %v", err)
	}
	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("active work was not canceled")
	}
}
