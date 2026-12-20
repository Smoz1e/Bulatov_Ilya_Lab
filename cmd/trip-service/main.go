package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/config"
	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/container"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
}

func run(ctx context.Context) (err error) {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	application, err := container.New(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		grpcStopped := make(chan struct{})
		go func() {
			application.GRPC.GracefulStop()
			close(grpcStopped)
		}()
		if shutdownErr := application.Server.Shutdown(shutdownCtx); shutdownErr != nil {
			err = errors.Join(err, fmt.Errorf("shutdown HTTP server: %w", shutdownErr))
			if closeErr := application.Server.Close(); closeErr != nil {
				err = errors.Join(err, fmt.Errorf("close HTTP server: %w", closeErr))
			}
		}
		select {
		case <-grpcStopped:
		case <-shutdownCtx.Done():
			application.GRPC.Stop()
		}
		if closeErr := application.Close(shutdownCtx); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close application: %w", closeErr))
		}
	}()

	listener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	serveErrors := make(chan error, 2)
	go func() { serveErrors <- application.GRPC.Serve(listener) }()
	go func() {
		serveErrors <- application.Server.ListenAndServe()
	}()
	application.Logger.Info("HTTP server started", "address", cfg.HTTPAddr)

	select {
	case serveErr := <-serveErrors:
		if errors.Is(serveErr, http.ErrServerClosed) {
			return nil
		}

		return fmt.Errorf("listen and serve: %w", serveErr)
	case <-ctx.Done():
		application.Logger.Info("shutting down HTTP server")

		return nil
	}
}
