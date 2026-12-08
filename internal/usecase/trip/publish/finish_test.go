package publish

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/google/uuid"

	domain "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/domain/trip"
)

type finishStub struct{ err error }

func (s finishStub) Finish(context.Context, uuid.UUID) (domain.Trip, error) {
	return domain.Trip{ID: uuid.New()}, s.err
}

type publisherStub struct {
	err   error
	calls int
}

func (s *publisherStub) Publish(context.Context, domain.Trip) error { s.calls++; return s.err }
func TestPublishFailureDoesNotFailFinish(t *testing.T) {
	publisher := &publisherStub{err: errors.New("offline")}
	f := New(finishStub{}, publisher, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if _, err := f.Finish(context.Background(), uuid.New()); err != nil || publisher.calls != 1 {
		t.Fatalf("err=%v calls=%d", err, publisher.calls)
	}
}

func TestFailedFinishDoesNotPublish(t *testing.T) {
	publisher := &publisherStub{}
	f := New(finishStub{err: domain.ErrTripNotFound}, publisher, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if _, err := f.Finish(context.Background(), uuid.New()); !errors.Is(err, domain.ErrTripNotFound) || publisher.calls != 0 {
		t.Fatalf("err=%v calls=%d", err, publisher.calls)
	}
}
