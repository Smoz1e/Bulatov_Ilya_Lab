package trip

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/infra/postgres/transaction"
	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/model"
)

func (repository *Repository) SavePosition(ctx context.Context, position model.Position) (model.Position, error) {
	insert, insertArgs, err := repository.builder.Insert("trip_positions").
		Columns("trip_id", "latitude", "longitude", "recorded_at").
		Values(position.TripID, position.Coordinates.Latitude, position.Coordinates.Longitude, position.RecordedAt).
		Suffix("RETURNING id").ToSql()
	if err != nil {
		return model.Position{}, fmt.Errorf("build insert position: %w", err)
	}
	update, updateArgs, err := repository.builder.Update("trips").
		Set("last_position_at", sq.Expr("GREATEST(last_position_at, ?)", position.RecordedAt)).
		Set("updated_at", sq.Expr("now()")).Where(sq.Eq{"id": position.TripID}).ToSql()
	if err != nil {
		return model.Position{}, fmt.Errorf("build update last position: %w", err)
	}
	queryCtx, cancel := context.WithTimeout(ctx, repository.queryTimeout)
	defer cancel()
	db := transaction.FromContext(queryCtx, repository.pool)
	if err := db.QueryRow(queryCtx, insert, insertArgs...).Scan(&position.ID); err != nil {
		return model.Position{}, fmt.Errorf("insert position: %w", err)
	}
	if _, err := db.Exec(queryCtx, update, updateArgs...); err != nil {
		return model.Position{}, fmt.Errorf("update last position: %w", err)
	}
	return position, nil
}

func (repository *Repository) ListPositions(ctx context.Context, id uuid.UUID) ([]model.Position, error) {
	query, args, err := repository.builder.Select("id", "trip_id", "latitude", "longitude", "recorded_at").
		From("trip_positions").Where(sq.Eq{"trip_id": id}).OrderBy("recorded_at", "id").ToSql()
	if err != nil {
		return nil, fmt.Errorf("build list positions: %w", err)
	}
	queryCtx, cancel := context.WithTimeout(ctx, repository.queryTimeout)
	defer cancel()
	rows, err := transaction.FromContext(queryCtx, repository.pool).Query(queryCtx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list positions: %w", err)
	}
	defer rows.Close()
	positions := make([]model.Position, 0)
	for rows.Next() {
		var position model.Position
		if err := rows.Scan(&position.ID, &position.TripID, &position.Coordinates.Latitude,
			&position.Coordinates.Longitude, &position.RecordedAt); err != nil {
			return nil, fmt.Errorf("scan position: %w", err)
		}
		positions = append(positions, position)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read positions: %w", err)
	}
	return positions, nil
}

func (repository *Repository) StaleTrips(ctx context.Context, after time.Duration) ([]model.StaleTrip, error) {
	query, args, err := repository.staleQuery(after).Columns("id", "driver_id").
		OrderBy("COALESCE(last_position_at, started_at)", "id").ToSql()
	if err != nil {
		return nil, fmt.Errorf("build stale trips query: %w", err)
	}
	queryCtx, cancel := context.WithTimeout(ctx, repository.queryTimeout)
	defer cancel()
	rows, err := transaction.FromContext(queryCtx, repository.pool).Query(queryCtx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select stale trips: %w", err)
	}
	defer rows.Close()
	var trips []model.StaleTrip
	for rows.Next() {
		var trip model.StaleTrip
		if err := rows.Scan(&trip.TripID, &trip.DriverID); err != nil {
			return nil, fmt.Errorf("scan stale trip: %w", err)
		}
		trips = append(trips, trip)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read stale trips: %w", err)
	}
	return trips, nil
}

func (repository *Repository) IsStale(ctx context.Context, id uuid.UUID, after time.Duration) (bool, error) {
	query, args, err := repository.staleQuery(after).Columns("1").Where(sq.Eq{"id": id}).ToSql()
	if err != nil {
		return false, fmt.Errorf("build stale trip check: %w", err)
	}
	queryCtx, cancel := context.WithTimeout(ctx, repository.queryTimeout)
	defer cancel()
	var found int
	err = transaction.FromContext(queryCtx, repository.pool).QueryRow(queryCtx, query, args...).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check stale trip: %w", err)
	}
	return true, nil
}

func (repository *Repository) staleQuery(after time.Duration) sq.SelectBuilder {
	return repository.builder.Select().From("trips").Where("status = 'active'").
		Where("COALESCE(last_position_at, started_at) < now() - (? * interval '1 second')", after.Seconds())
}
