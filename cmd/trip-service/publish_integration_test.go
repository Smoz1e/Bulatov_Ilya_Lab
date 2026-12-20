//go:build integration

package main

import (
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
)

func TestFinishReturnsSuccessWhenKafkaUnavailable(t *testing.T) {
	for _, timeout := range []string{"1s", "10s"} {
		t.Run(timeout, func(t *testing.T) { testFinishWithoutKafka(t, timeout) })
	}
}

func testFinishWithoutKafka(t *testing.T, writeTimeout string) {
	t.Helper()
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	id := uuid.New()
	_, err = pool.Exec(ctx, `INSERT INTO trips (id,user_id,driver_id,start_latitude,start_longitude,end_latitude,end_longitude,price,status,started_at)
		VALUES ($1,$2,$3,1,2,3,4,100,'active',now())`, id, uuid.New(), uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = pool.Exec(context.Background(), "DELETE FROM trips WHERE id=$1", id) }()

	broker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	go func() {
		for {
			conn, err := broker.Accept()
			if err != nil {
				return
			}
			go func() { <-ctx.Done(); _ = conn.Close() }()
		}
	}()

	binary := filepath.Join(t.TempDir(), "trip-service")
	if output, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, output)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	service := exec.Command(binary)
	service.Env = append(os.Environ(), "HTTP_ADDR="+address, "GRPC_ADDR=127.0.0.1:0", "BROKER_BROKERS="+broker.Addr().String(), "HTTP_WRITE_TIMEOUT="+writeTimeout)
	service.Stdout, service.Stderr = io.Discard, io.Discard
	if err := service.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- service.Wait() }()
	defer func() {
		_ = service.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-exited:
			if err != nil {
				t.Logf("service exit: %v", err)
			}
		case <-time.After(5 * time.Second):
			_ = service.Process.Kill()
			if err := <-exited; err != nil {
				t.Logf("forced service stop: %v", err)
			}
		}
	}()
	client := &http.Client{Timeout: 8 * time.Second}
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
	started := time.Now()
	response, err := client.Post("http://"+address+"/api/v1/trips/"+id.String()+"/finish", "application/json", nil)
	if err != nil {
		t.Fatalf("finish request: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}
	if elapsed := time.Since(started); elapsed >= 5*time.Second {
		t.Fatalf("finish took %s", elapsed)
	}
	var status string
	if err := pool.QueryRow(ctx, "SELECT status FROM trips WHERE id=$1", id).Scan(&status); err != nil || status != "completed" {
		t.Fatalf("status=%s err=%v", status, err)
	}
}
