package push

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pushv1 "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/generated/push/v1"
	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/grpc/observability"
)

type GRPCClient struct {
	conn    *grpc.ClientConn
	client  pushv1.PushServiceClient
	timeout time.Duration
}

func NewGRPC(address string, timeout time.Duration) (*GRPCClient, error) {
	if address == "" || timeout <= 0 {
		return nil, fmt.Errorf("invalid push gRPC configuration")
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(otelgrpc.NewClientHandler()), grpc.WithUnaryInterceptor(observability.Client()))
	if err != nil {
		return nil, fmt.Errorf("create push client: %w", err)
	}
	return &GRPCClient{conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout}, nil
}

func (c *GRPCClient) RequestPosition(ctx context.Context, trip, driver uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	_, err := c.client.SendPush(ctx, &pushv1.SendPushRequest{RequestId: uuid.NewString(), RecipientId: driver.String(), Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, Data: map[string]string{"trip_id": trip.String()}})
	if err != nil {
		return fmt.Errorf("send push: %w", err)
	}
	return nil
}

func (c *GRPCClient) Close() {
	if c.conn != nil {
		_ = c.conn.Close()
	}
}
