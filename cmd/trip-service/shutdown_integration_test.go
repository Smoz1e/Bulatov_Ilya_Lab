//go:build integration

package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	tripv1 "github.com/Smoz1e/Bulatov_Ilya_Lab/internal/generated/trip/v1"
)

func TestShutdownWhilePositionWaitsForDatabaseLock(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL is not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	id, userID, driverID := uuid.New(), uuid.New(), uuid.New()
	_, err = pool.Exec(ctx, `INSERT INTO trips (id,user_id,driver_id,start_latitude,start_longitude,end_latitude,end_longitude,price,status,started_at)
        VALUES ($1,$2,$3,1,2,3,4,100,'active',now())`, id, userID, driverID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = pool.Exec(ctx, "DELETE FROM trips WHERE id=$1", id) }()

	binary := filepath.Join(t.TempDir(), "trip-service")
	build := exec.Command("go", "build", "-o", binary, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, output)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	grpcListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcAddress := grpcListener.Addr().String()
	_ = grpcListener.Close()
	service := exec.Command(binary)
	service.Env = append(os.Environ(),
		"HTTP_ADDR="+address, "GRPC_ADDR="+grpcAddress, "LOG_LEVEL=info", "SHUTDOWN_TIMEOUT=250ms",
		"DATABASE_URL="+databaseURL, "DATABASE_MAX_CONNS=10", "DATABASE_MIN_CONNS=0",
		"DATABASE_MAX_CONN_LIFETIME=30m", "DATABASE_CONNECT_TIMEOUT=5s", "DATABASE_QUERY_TIMEOUT=10s",
		"HTTP_READ_TIMEOUT=5s", "HTTP_READ_HEADER_TIMEOUT=2s", "HTTP_WRITE_TIMEOUT=10s", "HTTP_IDLE_TIMEOUT=60s",
		"OTEL_SERVICE_NAME=trip-service", "OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318",
		"OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf", "OTEL_RESOURCE_ATTRIBUTES=service.namespace=tripgo",
		"OTEL_TRACES_SAMPLER=parentbased_always_on", "POSITION_CHECK_INTERVAL=30s", "POSITION_STALE_AFTER=60s",
		"POSITION_WORKERS=1", "POSITION_QUEUE_SIZE=10", "PUSH_REQUEST_TIMEOUT=1s")
	service.Stdout, service.Stderr = io.Discard, io.Discard
	if err := service.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- service.Wait() }()
	waited := false
	defer func() {
		if !waited {
			_ = service.Process.Kill()
			t.Logf("forced service stop: %v", <-exited)
		}
	}()
	client := &http.Client{Timeout: time.Second}
	ready := false
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(30 * time.Millisecond) {
		response, err := client.Get("http://" + address + "/health")
		if err == nil {
			_ = response.Body.Close()
			ready = true
			break
		}
	}
	if !ready {
		t.Fatal("service did not start")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, "SELECT id FROM trips WHERE id=$1 FOR UPDATE", id); err != nil {
		t.Fatal(err)
	}
	go func() {
		request, err := http.NewRequest(http.MethodPost, "http://"+address+"/api/v1/trips/"+id.String()+"/positions", bytes.NewBufferString(`{"coordinates":{"latitude":1,"longitude":2},"recorded_at":"2026-01-01T00:00:00Z"}`))
		if err == nil {
			request.Header.Set("Content-Type", "application/json")
			if response, err := http.DefaultClient.Do(request); err == nil {
				_, _ = io.Copy(io.Discard, response.Body)
				_ = response.Body.Close()
			}
		}
	}()
	blocked := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var count int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE '%FOR UPDATE%'`).Scan(&count)
		if err != nil {
			t.Fatal(err)
		}
		if count > 0 {
			blocked = true
			break
		}
	}
	if !blocked {
		t.Fatal("position request did not wait for database lock")
	}
	grpcConn, err := grpc.NewClient(grpcAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer grpcConn.Close()
	grpcClient := tripv1.NewTripServiceClient(grpcConn)
	requestCtx, requestCancel := context.WithTimeout(context.Background(), time.Second)
	_, err = grpcClient.GetTrip(requestCtx, &tripv1.GetTripRequest{TripId: id.String()})
	requestCancel()
	if err != nil {
		t.Fatalf("gRPC is not ready: %v", err)
	}
	start := time.Now()
	if err := service.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	grpcStopped := false
	for deadline := time.Now().Add(150 * time.Millisecond); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		requestCtx, requestCancel = context.WithTimeout(context.Background(), 40*time.Millisecond)
		_, err = grpcClient.GetTrip(requestCtx, &tripv1.GetTripRequest{TripId: id.String()})
		requestCancel()
		if status.Code(err) == codes.Unavailable {
			grpcStopped = true
			break
		}
	}
	if !grpcStopped {
		t.Error("gRPC accepted requests during shutdown")
	}
	select {
	case err := <-exited:
		waited = true
		if err != nil {
			t.Fatalf("service exit: %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("shutdown took %s with a 250ms timeout", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("service did not stop within one second")
	}
}
