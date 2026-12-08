package trip

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/domain/trip"
	pb "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/generated/trip/v1"
	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/model"
)

type serviceStub struct {
	value    domain.Trip
	err      error
	position model.Position
}

func (f *serviceStub) Create(context.Context, model.CreateTripInput) (domain.Trip, error) {
	return f.value, f.err
}

func (f *serviceStub) Get(context.Context, uuid.UUID) (domain.Trip, error) { return f.value, f.err }

func (f *serviceStub) Finish(context.Context, uuid.UUID) (domain.Trip, error) { return f.value, f.err }

func (f *serviceStub) Save(context.Context, model.Position) (model.Position, error) {
	return f.position, f.err
}

func (f *serviceStub) List(context.Context, uuid.UUID) ([]model.Position, error) {
	return []model.Position{f.position}, f.err
}

func TestMethodsUseSharedServices(t *testing.T) {
	id := uuid.New()
	stub := &serviceStub{value: domain.Trip{ID: id, UserID: uuid.New(), DriverID: uuid.New(), Status: domain.StatusActive, StartedAt: time.Now()}, position: model.Position{ID: 1, TripID: id, RecordedAt: time.Now()}}
	s := New(stub, stub, stub, stub)
	point := &pb.Coordinates{Latitude: 1, Longitude: 2}
	if v, err := s.CreateTrip(context.Background(), &pb.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString(), StartPoint: point, EndPoint: point}); err != nil || v.GetId() != id.String() {
		t.Fatalf("create: %v %v", v, err)
	}
	if v, err := s.GetTrip(context.Background(), &pb.GetTripRequest{TripId: id.String()}); err != nil || v.GetId() != id.String() {
		t.Fatalf("get: %v %v", v, err)
	}
	if v, err := s.FinishTrip(context.Background(), &pb.FinishTripRequest{TripId: id.String()}); err != nil || v.GetId() != id.String() {
		t.Fatalf("finish: %v %v", v, err)
	}
	if v, err := s.AddPosition(context.Background(), &pb.AddPositionRequest{TripId: id.String(), Coordinates: point, RecordedAt: timestamppb.Now()}); err != nil || v.GetId() != 1 {
		t.Fatalf("add: %v %v", v, err)
	}
	if v, err := s.ListPositions(context.Background(), &pb.ListPositionsRequest{TripId: id.String()}); err != nil || len(v.GetPositions()) != 1 {
		t.Fatalf("list: %v %v", v, err)
	}
	stub.err = domain.ErrTripNotFound
	if _, err := s.GetTrip(context.Background(), &pb.GetTripRequest{TripId: id.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("get error: %v", err)
	}
	if _, err := s.GetTrip(context.Background(), &pb.GetTripRequest{TripId: "bad"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid UUID: %v", err)
	}
}

func TestMethodsMapErrors(t *testing.T) {
	id := uuid.NewString()
	point := &pb.Coordinates{Latitude: 1, Longitude: 2}
	for _, tc := range []struct {
		err  error
		code codes.Code
	}{
		{&domain.ValidationError{Field: "test"}, codes.InvalidArgument},
		{domain.ErrTripNotFound, codes.NotFound},
		{domain.ErrTripCompleted, codes.FailedPrecondition},
		{domain.ErrDriverBusy, codes.AlreadyExists},
		{errors.New("private database details"), codes.Internal},
	} {
		stub := &serviceStub{err: tc.err}
		s := New(stub, stub, stub, stub)
		ctx := context.Background()
		calls := []func() error{
			func() error {
				_, err := s.CreateTrip(ctx, &pb.CreateTripRequest{UserId: id, DriverId: id, StartPoint: point, EndPoint: point})
				return err
			},
			func() error { _, err := s.GetTrip(ctx, &pb.GetTripRequest{TripId: id}); return err },
			func() error { _, err := s.FinishTrip(ctx, &pb.FinishTripRequest{TripId: id}); return err },
			func() error {
				_, err := s.AddPosition(ctx, &pb.AddPositionRequest{TripId: id, Coordinates: point, RecordedAt: timestamppb.Now()})
				return err
			},
			func() error { _, err := s.ListPositions(ctx, &pb.ListPositionsRequest{TripId: id}); return err },
		}
		for _, call := range calls {
			err := call()
			if status.Code(err) != tc.code {
				t.Errorf("%v: got %v, want %v", tc.err, err, tc.code)
			}
		}
	}
}

func TestOptionalTimesAndMissingFields(t *testing.T) {
	if stamp(nil) != nil {
		t.Fatal("nil time should not produce timestamp")
	}
	zero := time.Time{}
	if stamp(&zero) != nil {
		t.Fatal("zero time should not produce timestamp")
	}
	s := New(nil, nil, nil, nil)
	if _, err := s.CreateTrip(context.Background(), nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("nil create request: %v", err)
	}
	if _, err := s.AddPosition(context.Background(), &pb.AddPositionRequest{TripId: uuid.NewString()}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing position: %v", err)
	}
}
