package position

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/Smoz1e/Bulatov_Ilya_Lab/internal/model"
)

func TestCreatePositionRejectsMissingFields(t *testing.T) {
	for _, body := range []string{
		`{"recorded_at":"2026-01-01T00:00:00Z"}`,
		`{"coordinates":{"latitude":0},"recorded_at":"2026-01-01T00:00:00Z"}`,
		`{"coordinates":{"latitude":0,"longitude":0}}`,
		`{"coordinates":{"latitude":0,"longitude":0},"recorded_at":"2026-01-01T00:00:00Z","other":1}`,
		`{"coordinates":{"latitude":1,"longitude":2,"Latitude":45},"recorded_at":"2026-01-01T00:00:00Z"}`,
		`{"coordinates":{"latitude":1,"longitude":2},"recorded_at":"2026-01-01T00:00:00Z","Recorded_At":"2026-01-02T00:00:00Z"}`,
	} {
		service := NewMockusecase(gomock.NewController(t))
		request := httptest.NewRequest(http.MethodPost, "/positions", strings.NewReader(body))
		response := httptest.NewRecorder()
		New(service).Create(response, request, uuid.New())
		if response.Code != http.StatusBadRequest {
			t.Errorf("body %s: status=%d", body, response.Code)
		}
	}
}

func TestCreatePositionReturnsCreated(t *testing.T) {
	service := NewMockusecase(gomock.NewController(t))
	service.EXPECT().Save(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, value model.Position) (model.Position, error) {
		value.ID = 42
		return value, nil
	})
	body := `{"coordinates":{"latitude":0,"longitude":0},"recorded_at":"` + time.Now().UTC().Format(time.RFC3339) + `"}`
	response := httptest.NewRecorder()
	New(service).Create(response, httptest.NewRequest(http.MethodPost, "/positions", strings.NewReader(body)), uuid.New())
	if response.Code != http.StatusCreated {
		t.Fatalf("status=%d", response.Code)
	}
}
