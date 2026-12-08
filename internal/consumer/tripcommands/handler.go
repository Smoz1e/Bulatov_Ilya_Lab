package tripcommands

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	domain "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/domain/trip"
	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/model"
)

type transactionManager interface {
	Do(context.Context, func(context.Context) error) error
}
type inbox interface {
	Lock(context.Context, uuid.UUID) (bool, error)
	Add(context.Context, uuid.UUID, uuid.UUID) error
}
type creator interface {
	Create(context.Context, model.CreateTripInput) (domain.Trip, error)
}
type Handler struct {
	tx      transactionManager
	inbox   inbox
	creator creator
}

func New(tx transactionManager, inbox inbox, creator creator) *Handler {
	return &Handler{tx: tx, inbox: inbox, creator: creator}
}

func (h *Handler) Process(ctx context.Context, data []byte) (bool, error) {
	var command struct {
		CommandID  string `json:"command_id"`
		UserID     string `json:"user_id"`
		DriverID   string `json:"driver_id"`
		StartPoint *struct {
			Latitude  *float64 `json:"latitude"`
			Longitude *float64 `json:"longitude"`
		} `json:"start_point"`
		EndPoint *struct {
			Latitude  *float64 `json:"latitude"`
			Longitude *float64 `json:"longitude"`
		} `json:"end_point"`
		Price    *int64     `json:"price"`
		IssuedAt *time.Time `json:"issued_at"`
	}
	if err := json.Unmarshal(data, &command); err != nil {
		return false, fmt.Errorf("invalid JSON: %w", err)
	}
	commandID, e1 := uuid.Parse(command.CommandID)
	userID, e2 := uuid.Parse(command.UserID)
	driverID, e3 := uuid.Parse(command.DriverID)
	if e1 != nil || e2 != nil || e3 != nil || commandID == uuid.Nil || userID == uuid.Nil || driverID == uuid.Nil || command.Price == nil || command.IssuedAt == nil || command.IssuedAt.IsZero() || command.StartPoint == nil || command.EndPoint == nil {
		return false, fmt.Errorf("missing or invalid command fields")
	}
	if command.StartPoint.Latitude == nil || command.StartPoint.Longitude == nil || command.EndPoint.Latitude == nil || command.EndPoint.Longitude == nil {
		return false, fmt.Errorf("missing coordinates")
	}
	input := model.CreateTripInput{UserID: userID, DriverID: driverID, StartPoint: model.Coordinates{Latitude: *command.StartPoint.Latitude, Longitude: *command.StartPoint.Longitude}, EndPoint: model.Coordinates{Latitude: *command.EndPoint.Latitude, Longitude: *command.EndPoint.Longitude}, Price: *command.Price}
	duplicate := false
	err := h.tx.Do(ctx, func(txCtx context.Context) error {
		exists, err := h.inbox.Lock(txCtx, commandID)
		if err != nil {
			return err
		}
		if exists {
			duplicate = true
			return nil
		}
		value, err := h.creator.Create(txCtx, input)
		if err != nil {
			return err
		}
		return h.inbox.Add(txCtx, commandID, value.ID)
	})
	return duplicate, err
}
