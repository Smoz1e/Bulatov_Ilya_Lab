package observability

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func Server(logger *slog.Logger) grpc.UnaryServerInterceptor {
	histogram, _ := otel.Meter("trip-service").Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (response any, err error) {
		started := time.Now()
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(ctx, "gRPC panic", "method", info.FullMethod, "panic", recovered)
				err = status.Error(codes.Internal, "internal error")
			}
			code := status.Code(err)
			histogram.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("rpc.method", info.FullMethod), attribute.Int("rpc.grpc.status_code", int(code))))
			logger.InfoContext(ctx, "gRPC request", "method", info.FullMethod, "status", code.String(), "duration", time.Since(started))
		}()
		return handler(ctx, req)
	}
}

func Client() grpc.UnaryClientInterceptor {
	histogram, _ := otel.Meter("trip-service").Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		started := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		histogram.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("rpc.method", method), attribute.Int("rpc.grpc.status_code", int(status.Code(err)))))
		return err
	}
}
