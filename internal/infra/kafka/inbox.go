package kafka

import (
	"context"
	"fmt"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/infra/postgres/transaction"
)

type Inbox struct{ pool *pgxpool.Pool }

func NewInbox(pool *pgxpool.Pool) *Inbox { return &Inbox{pool: pool} }
func (i *Inbox) Lock(ctx context.Context, id uuid.UUID) (bool, error) {
	db := transaction.FromContext(ctx, i.pool)
	builder := sq.StatementBuilder.PlaceholderFormat(sq.Dollar)
	query, args, err := builder.Select().Column(sq.Expr("pg_advisory_xact_lock(hashtextextended(?, 0))", id.String())).ToSql()
	if err != nil {
		return false, fmt.Errorf("build lock command: %w", err)
	}
	if _, err := db.Exec(ctx, query, args...); err != nil {
		return false, fmt.Errorf("lock command: %w", err)
	}
	query, args, err = builder.Select().Column(sq.Expr("EXISTS (SELECT 1 FROM processed_commands WHERE command_id = ?)", id)).ToSql()
	if err != nil {
		return false, fmt.Errorf("build check command: %w", err)
	}
	var exists bool
	if err := db.QueryRow(ctx, query, args...).Scan(&exists); err != nil {
		return false, fmt.Errorf("check command: %w", err)
	}
	return exists, nil
}

func (i *Inbox) Add(ctx context.Context, id, trip uuid.UUID) error {
	query, args, err := sq.StatementBuilder.PlaceholderFormat(sq.Dollar).Insert("processed_commands").Columns("command_id", "trip_id").Values(id, trip).ToSql()
	if err != nil {
		return fmt.Errorf("build record command: %w", err)
	}
	_, err = transaction.FromContext(ctx, i.pool).Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("record command: %w", err)
	}
	return nil
}
