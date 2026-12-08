package publish

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	domain "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/domain/trip"
)

type finisher interface {
	Finish(context.Context, uuid.UUID) (domain.Trip, error)
}
type publisher interface {
	Publish(context.Context, domain.Trip) error
}
type Finisher struct {
	next      finisher
	publisher publisher
	logger    *slog.Logger
}

func New(next finisher, publisher publisher, logger *slog.Logger) *Finisher {
	return &Finisher{next: next, publisher: publisher, logger: logger}
}

//nolint:unparam // This method implements the transport's finish interface.
func (f *Finisher) Finish(ctx context.Context, id uuid.UUID) (domain.Trip, error) {
	value, err := f.next.Finish(ctx, id)
	if err != nil {
		return domain.Trip{}, err
	}
	if err := f.publisher.Publish(ctx, value); err != nil {
		f.logger.ErrorContext(ctx, "publish trip completed", "trip_id", id, "error", err)
	}
	return value, nil
}
