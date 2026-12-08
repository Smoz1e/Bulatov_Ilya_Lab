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
	created  model.CreateTripInput
	saved    model.Position
	listed   uuid.UUID
	items    []model.Position
}

func (f *serviceStub) Create(_ context.Context, input model.CreateTripInput) (domain.Trip, error) {
	f.created = input
	return f.value, f.err
}

func (f *serviceStub) Get(context.Context, uuid.UUID) (domain.Trip, error) { return f.value, f.err }

func (f *serviceStub) Finish(context.Context, uuid.UUID) (domain.Trip, error) { return f.value, f.err }

func (f *serviceStub) Save(_ context.Context, position model.Position) (model.Position, error) {
	f.saved = position
	return f.position, f.err
}

func (f *serviceStub) List(_ context.Context, id uuid.UUID) ([]model.Position, error) {
	f.listed = id
	if f.items != nil {
		return f.items, f.err
	}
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

func TestTripAndPositionTimes(t *testing.T) {
	started := time.Date(2026, 12, 8, 8, 30, 0, 123, time.UTC)
	finished := started.Add(time.Hour)
	lastPosition := started.Add(30 * time.Minute)
	value := tripToProto(domain.Trip{StartedAt: started, FinishedAt: &finished, LastPositionAt: &lastPosition})
	if !value.GetStartedAt().AsTime().Equal(started) || !value.GetFinishedAt().AsTime().Equal(finished) || !value.GetLastPositionAt().AsTime().Equal(lastPosition) {
		t.Fatalf("trip timestamps: %v", value)
	}
	zero := time.Time{}
	value = tripToProto(domain.Trip{FinishedAt: &zero})
	if value.GetStartedAt() != nil || value.GetFinishedAt() != nil || value.GetLastPositionAt() != nil {
		t.Fatalf("zero and absent timestamps: %v", value)
	}
	position := positionToProto(model.Position{RecordedAt: started})
	if !position.GetRecordedAt().AsTime().Equal(started) {
		t.Fatalf("position timestamp: %v", position)
	}
	if positionToProto(model.Position{}).GetRecordedAt() != nil {
		t.Fatal("zero position time must be absent")
	}
}

func TestRequestValuesReachUseCases(t *testing.T) {
	userID, driverID, tripID := uuid.New(), uuid.New(), uuid.New()
	recorded := time.Date(2026, 12, 8, 8, 30, 0, 0, time.UTC)
	stub := &serviceStub{}
	s := New(stub, stub, stub, stub)
	_, err := s.CreateTrip(context.Background(), &pb.CreateTripRequest{
		UserId: userID.String(), DriverId: driverID.String(),
		StartPoint: &pb.Coordinates{Latitude: 1, Longitude: 2},
		EndPoint:   &pb.Coordinates{Latitude: 3, Longitude: 4}, Price: 500,
	})
	if err != nil {
		t.Fatal(err)
	}
	if stub.created.UserID != userID || stub.created.DriverID != driverID || stub.created.StartPoint != (model.Coordinates{Latitude: 1, Longitude: 2}) || stub.created.EndPoint != (model.Coordinates{Latitude: 3, Longitude: 4}) || stub.created.Price != 500 {
		t.Fatalf("create input: %+v", stub.created)
	}
	_, err = s.AddPosition(context.Background(), &pb.AddPositionRequest{TripId: tripID.String(), Coordinates: &pb.Coordinates{Latitude: 5, Longitude: 6}, RecordedAt: timestamppb.New(recorded)})
	if err != nil {
		t.Fatal(err)
	}
	if stub.saved.TripID != tripID || stub.saved.Coordinates != (model.Coordinates{Latitude: 5, Longitude: 6}) || !stub.saved.RecordedAt.Equal(recorded) {
		t.Fatalf("saved position: %+v", stub.saved)
	}
	_, err = s.AddPosition(context.Background(), &pb.AddPositionRequest{TripId: tripID.String(), Coordinates: &pb.Coordinates{}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing recorded_at: %v", err)
	}
}

func TestListPositionsFilters(t *testing.T) {
	id := uuid.New()
	start := time.Date(2026, 12, 8, 8, 0, 0, 0, time.UTC)
	stub := &serviceStub{items: []model.Position{
		{ID: 1, RecordedAt: start},
		{ID: 2, RecordedAt: start.Add(time.Minute)},
		{ID: 3, RecordedAt: start.Add(2 * time.Minute)},
	}}
	s := New(stub, stub, stub, stub)
	cases := []struct {
		name     string
		from, to *timestamppb.Timestamp
		limit    int32
		want     []int64
	}{
		{name: "without filters", want: []int64{1, 2, 3}},
		{name: "inclusive range", from: timestamppb.New(start.Add(time.Minute)), to: timestamppb.New(start.Add(2 * time.Minute)), want: []int64{2, 3}},
		{name: "limit", from: timestamppb.New(start.Add(time.Minute)), limit: 1, want: []int64{2}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.ListPositions(context.Background(), &pb.ListPositionsRequest{TripId: id.String(), From: tc.from, To: tc.to, Limit: tc.limit})
			if err != nil || stub.listed != id || len(got.GetPositions()) != len(tc.want) {
				t.Fatalf("positions=%v id=%v error=%v", got, stub.listed, err)
			}
			for i, want := range tc.want {
				if got.GetPositions()[i].GetId() != want {
					t.Fatalf("position %d: got %d want %d", i, got.GetPositions()[i].GetId(), want)
				}
			}
		})
	}
	_, err := s.ListPositions(context.Background(), &pb.ListPositionsRequest{TripId: id.String(), Limit: -1})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("negative limit: %v", err)
	}
}
