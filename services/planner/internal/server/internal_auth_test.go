package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"fitness-platform/pkg/middleware"
	"fitness-platform/services/planner/internal/domain"
	"fitness-platform/services/planner/internal/handler"
	"fitness-platform/services/planner/internal/repository"
	"fitness-platform/services/planner/internal/service"
)

type remindersRepoStub struct {
	repository.PlannerRepository
	calls int
}

func (s *remindersRepoStub) GetUpcomingWorkouts(
	ctx context.Context,
	from, to time.Time,
) ([]domain.WorkoutReminder, error) {
	s.calls++

	return []domain.WorkoutReminder{}, nil
}

func TestInternalRemindersAuth(t *testing.T) {
	const internalToken = "test-internal-token"

	tests := []struct {
		name      string
		token     string
		wantCode  int
		wantCalls int
	}{
		{
			name:      "missing token",
			wantCode:  http.StatusUnauthorized,
			wantCalls: 0,
		},
		{
			name:      "invalid token",
			token:     "wrong-token",
			wantCode:  http.StatusUnauthorized,
			wantCalls: 0,
		},
		{
			name:      "valid token",
			token:     internalToken,
			wantCode:  http.StatusOK,
			wantCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := &remindersRepoStub{}

			plannerService := service.NewPlannerService(repo)

			plannerHandler := handler.NewPlannerHandler(
				plannerService,
			)

			router := newRouter(
				plannerHandler,
				"test-jwt-secret",
				internalToken,
				time.Second,
			)

			req := httptest.NewRequest(
				http.MethodGet,
				"/internal/reminders",
				nil,
			)

			if tt.token != "" {
				req.Header.Set(
					middleware.InternalTokenHeader,
					tt.token,
				)
			}

			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != tt.wantCode {
				t.Fatalf(
					"got status %d, want %d",
					rec.Code,
					tt.wantCode,
				)
			}

			if repo.calls != tt.wantCalls {
				t.Fatalf(
					"repository calls = %d, want %d",
					repo.calls,
					tt.wantCalls,
				)
			}
		})
	}
}

func TestRunREST_RejectsEmptyInternalToken(t *testing.T) {
	_, err := RunREST(
		":0",
		nil,
		"test-jwt-secret",
		"",
		time.Second,
	)

	if err == nil {
		t.Fatal("expected error for empty internal token")
	}
}
