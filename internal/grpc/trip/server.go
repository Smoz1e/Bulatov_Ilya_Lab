package trip

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/domain/trip"
	pb "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/generated/trip/v1"
	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/model"
)

type creator interface {
	Create(context.Context, model.CreateTripInput) (domain.Trip, error)
}
type getter interface {
	Get(context.Context, uuid.UUID) (domain.Trip, error)
}
type finisher interface {
	Finish(context.Context, uuid.UUID) (domain.Trip, error)
}
type positions interface {
	Save(context.Context, model.Position) (model.Position, error)
	List(context.Context, uuid.UUID) ([]model.Position, error)
}

type Server struct {
	pb.UnimplementedTripServiceServer
	create    creator
	get       getter
	finish    finisher
	positions positions
}

func New(create creator, get getter, finish finisher, positions positions) *Server {
	return &Server{create: create, get: get, finish: finish, positions: positions}
}

func parseID(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, &domain.ValidationError{Field: field, Message: "invalid UUID"}
	}
	return id, nil
}

func coordinates(p *pb.Coordinates) (model.Coordinates, error) {
	if p == nil {
		return model.Coordinates{}, &domain.ValidationError{Field: "coordinates", Message: "required"}
	}
	return model.Coordinates{Latitude: p.Latitude, Longitude: p.Longitude}, nil
}

func (s *Server) CreateTrip(ctx context.Context, req *pb.CreateTripRequest) (*pb.Trip, error) {
	user, err := parseID(req.GetUserId(), "user_id")
	if err != nil {
		return nil, toStatus(err)
	}
	driver, err := parseID(req.GetDriverId(), "driver_id")
	if err != nil {
		return nil, toStatus(err)
	}
	start, err := coordinates(req.GetStartPoint())
	if err != nil {
		return nil, toStatus(err)
	}
	end, err := coordinates(req.GetEndPoint())
	if err != nil {
		return nil, toStatus(err)
	}
	value, err := s.create.Create(ctx, model.CreateTripInput{UserID: user, DriverID: driver, StartPoint: start, EndPoint: end, Price: req.GetPrice()})
	if err != nil {
		return nil, toStatus(err)
	}
	return tripToProto(value), nil
}

func (s *Server) GetTrip(ctx context.Context, req *pb.GetTripRequest) (*pb.Trip, error) {
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, toStatus(err)
	}
	value, err := s.get.Get(ctx, id)
	if err != nil {
		return nil, toStatus(err)
	}
	return tripToProto(value), nil
}

func (s *Server) FinishTrip(ctx context.Context, req *pb.FinishTripRequest) (*pb.Trip, error) {
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, toStatus(err)
	}
	value, err := s.finish.Finish(ctx, id)
	if err != nil {
		return nil, toStatus(err)
	}
	return tripToProto(value), nil
}

func (s *Server) AddPosition(ctx context.Context, req *pb.AddPositionRequest) (*pb.Position, error) {
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, toStatus(err)
	}
	point, err := coordinates(req.GetCoordinates())
	if err != nil {
		return nil, toStatus(err)
	}
	timestamp := req.GetRecordedAt()
	if timestamp == nil || timestamp.CheckValid() != nil {
		return nil, toStatus(&domain.ValidationError{Field: "recorded_at", Message: "invalid timestamp"})
	}
	value, err := s.positions.Save(ctx, model.Position{TripID: id, Coordinates: point, RecordedAt: timestamp.AsTime()})
	if err != nil {
		return nil, toStatus(err)
	}
	return positionToProto(value), nil
}

func (s *Server) ListPositions(ctx context.Context, req *pb.ListPositionsRequest) (*pb.ListPositionsResponse, error) {
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, toStatus(err)
	}
	if req.GetLimit() < 0 || (req.GetFrom() != nil && req.GetFrom().CheckValid() != nil) || (req.GetTo() != nil && req.GetTo().CheckValid() != nil) {
		return nil, toStatus(&domain.ValidationError{Field: "filter", Message: "invalid filter"})
	}
	values, err := s.positions.List(ctx, id)
	if err != nil {
		return nil, toStatus(err)
	}
	result := &pb.ListPositionsResponse{}
	for _, value := range values {
		if req.GetFrom() != nil && value.RecordedAt.Before(req.GetFrom().AsTime()) {
			continue
		}
		if req.GetTo() != nil && value.RecordedAt.After(req.GetTo().AsTime()) {
			continue
		}
		if req.GetLimit() > 0 && len(result.Positions) >= int(req.GetLimit()) {
			break
		}
		result.Positions = append(result.Positions, positionToProto(value))
	}
	return result, nil
}

func stamp(value *time.Time) *timestamppb.Timestamp {
	if value == nil || value.IsZero() {
		return nil
	}
	return timestamppb.New(*value)
}

func pointToProto(p model.Coordinates) *pb.Coordinates {
	return &pb.Coordinates{Latitude: p.Latitude, Longitude: p.Longitude}
}

func positionToProto(p model.Position) *pb.Position {
	return &pb.Position{Id: p.ID, TripId: p.TripID.String(), Coordinates: pointToProto(p.Coordinates), RecordedAt: stamp(&p.RecordedAt)}
}

func tripToProto(t domain.Trip) *pb.Trip {
	status := pb.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch t.Status {
	case domain.StatusActive:
		status = pb.TripStatus_TRIP_STATUS_ACTIVE
	case domain.StatusCompleted:
		status = pb.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &pb.Trip{Id: t.ID.String(), UserId: t.UserID.String(), DriverId: t.DriverID.String(), StartPoint: pointToProto(t.StartPoint), EndPoint: pointToProto(t.EndPoint), Price: t.Price, Status: status, StartedAt: stamp(&t.StartedAt), FinishedAt: stamp(t.FinishedAt), LastPositionAt: stamp(t.LastPositionAt)}
}
