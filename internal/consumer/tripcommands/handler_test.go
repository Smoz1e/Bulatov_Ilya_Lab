package tripcommands

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"

	domain "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/domain/trip"
	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/model"
)

type transactionStub struct{}

func (transactionStub) Do(ctx context.Context, f func(context.Context) error) error { return f(ctx) }

type inboxStub struct{ seen bool }

func (i *inboxStub) Lock(context.Context, uuid.UUID) (bool, error)   { return i.seen, nil }
func (i *inboxStub) Add(context.Context, uuid.UUID, uuid.UUID) error { i.seen = true; return nil }

type creatorStub struct{ calls int }

func (c *creatorStub) Create(context.Context, model.CreateTripInput) (domain.Trip, error) {
	c.calls++
	return domain.Trip{ID: uuid.New()}, nil
}

func TestCommandAndDuplicate(t *testing.T) {
	inbox := &inboxStub{}
	creator := &creatorStub{}
	handler := New(transactionStub{}, inbox, creator)
	data := []byte(fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":1,"longitude":2},"price":1,"issued_at":"2026-01-01T00:00:00Z"}`, uuid.NewString(), uuid.NewString(), uuid.NewString()))
	duplicate, err := handler.Process(context.Background(), data)
	if err != nil || duplicate {
		t.Fatalf("first: duplicate=%v err=%v", duplicate, err)
	}
	duplicate, err = handler.Process(context.Background(), data)
	if err != nil || !duplicate || creator.calls != 1 {
		t.Fatalf("second: duplicate=%v calls=%d err=%v", duplicate, creator.calls, err)
	}
}

func TestInvalidCommand(t *testing.T) {
	handler := New(transactionStub{}, &inboxStub{}, &creatorStub{})
	for _, data := range []string{`invalid`, `{}`, `{"price": 0}`} {
		if _, err := handler.Process(context.Background(), []byte(data)); err == nil {
			t.Errorf("accepted %s", data)
		}
	}
}
