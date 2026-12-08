package push

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	pushv1 "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/generated/push/v1"
)

type fakeGRPCPush struct {
	request  *pushv1.SendPushRequest
	deadline bool
}

func (f *fakeGRPCPush) SendPush(ctx context.Context, req *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
	f.request = req
	_, f.deadline = ctx.Deadline()
	return &pushv1.SendPushResponse{}, nil
}

func TestGRPCRequestPosition(t *testing.T) {
	service := &fakeGRPCPush{}
	client := &GRPCClient{client: service, timeout: time.Second}
	trip, driver := uuid.New(), uuid.New()
	if err := client.RequestPosition(context.Background(), trip, driver); err != nil {
		t.Fatal(err)
	}
	if service.request.GetRecipientId() != driver.String() || service.request.GetData()["trip_id"] != trip.String() || service.request.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION || !service.deadline {
		t.Fatalf("unexpected request: %v", service.request)
	}
}
