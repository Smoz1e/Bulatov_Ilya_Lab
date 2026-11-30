package position

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/domain/trip"
	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/model"
)

func TestSavePositionRequiresActiveTrip(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo, tx := NewMockrepository(ctrl), NewMocktransactionManager(ctrl)
	cancel, metrics := NewMockcanceller(ctrl), NewMockmetrics(ctrl)
	id := uuid.New()
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) })
	repo.EXPECT().GetForUpdate(gomock.Any(), id).Return(trip.Trip{Status: trip.StatusCompleted}, nil)
	_, err := New(repo, tx, cancel, metrics, time.Now).Save(context.Background(), model.Position{TripID: id, RecordedAt: time.Now()})
	if !errors.Is(err, trip.ErrTripCompleted) {
		t.Fatalf("error = %v", err)
	}
}

func TestSavePositionCancelsOnlyAfterCommit(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo, tx := NewMockrepository(ctrl), NewMocktransactionManager(ctrl)
	cancel, metrics := NewMockcanceller(ctrl), NewMockmetrics(ctrl)
	id := uuid.New()
	failure := errors.New("commit failed")
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		if err := fn(ctx); err != nil {
			return err
		}
		return failure
	})
	repo.EXPECT().GetForUpdate(gomock.Any(), id).Return(trip.Trip{Status: trip.StatusActive}, nil)
	repo.EXPECT().SavePosition(gomock.Any(), gomock.Any()).Return(model.Position{ID: 42}, nil)
	_, err := New(repo, tx, cancel, metrics, time.Now).Save(context.Background(), model.Position{TripID: id, RecordedAt: time.Now()})
	if !errors.Is(err, failure) {
		t.Fatalf("error = %v", err)
	}
}

func TestSaveRejectsInvalidCoordinatesAndFutureTimestamp(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ctrl := gomock.NewController(t)
	usecase := New(NewMockrepository(ctrl), NewMocktransactionManager(ctrl), NewMockcanceller(ctrl), NewMockmetrics(ctrl), func() time.Time { return now })
	for _, p := range []model.Position{
		{TripID: uuid.New(), Coordinates: model.Coordinates{Latitude: 91}, RecordedAt: now},
		{TripID: uuid.New(), Coordinates: model.Coordinates{Longitude: -181}, RecordedAt: now},
		{TripID: uuid.New(), RecordedAt: now.Add(time.Minute + time.Second)},
		{TripID: uuid.New()},
	} {
		var validation *trip.ValidationError
		if _, err := usecase.Save(context.Background(), p); !errors.As(err, &validation) {
			t.Errorf("position %#v: got %v", p, err)
		}
	}
}

func TestSavePositionCancelsQueueAfterSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo, tx := NewMockrepository(ctrl), NewMocktransactionManager(ctrl)
	cancel, metrics := NewMockcanceller(ctrl), NewMockmetrics(ctrl)
	id := uuid.New()
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) })
	repo.EXPECT().GetForUpdate(gomock.Any(), id).Return(trip.Trip{Status: trip.StatusActive}, nil)
	repo.EXPECT().SavePosition(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, value model.Position) (model.Position, error) {
		value.ID = 42
		return value, nil
	})
	cancel.EXPECT().Cancel(id)
	metrics.EXPECT().PositionSaved(gomock.Any())
	saved, err := New(repo, tx, cancel, metrics, time.Now).Save(context.Background(), model.Position{TripID: id, RecordedAt: time.Now()})
	if err != nil || saved.ID != 42 {
		t.Fatalf("error=%v saved=%v", err, saved)
	}
}
