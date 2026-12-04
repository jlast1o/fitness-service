package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestInternalTokenAuth(t *testing.T) {
	tests := []struct {
		name          string
		expectedToken string
		providedToken string
		wantStatus    int
		wantNext      bool
	}{
		{
			name:          "valid token",
			expectedToken: "secret-token",
			providedToken: "secret-token",
			wantStatus:    http.StatusNoContent,
			wantNext:      true,
		},
		{
			name:          "missing token",
			expectedToken: "secret-token",
			providedToken: "",
			wantStatus:    http.StatusUnauthorized,
			wantNext:      false,
		},
		{
			name:          "invalid token",
			expectedToken: "secret-token",
			providedToken: "wrong-token",
			wantStatus:    http.StatusUnauthorized,
			wantNext:      false,
		},
		{
			name:          "empty configured secret",
			expectedToken: "",
			providedToken: "secret-token",
			wantStatus:    http.StatusUnauthorized,
			wantNext:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nextCalled := false

			next := http.HandlerFunc(
				func(w http.ResponseWriter, r *http.Request) {
					nextCalled = true
					w.WriteHeader(http.StatusNoContent)
				},
			)

			handler := InternalTokenAuth(
				tt.expectedToken,
			)(next)

			req := httptest.NewRequest(
				http.MethodGet,
				"/internal/reminders",
				nil,
			)

			if tt.providedToken != "" {
				req.Header.Set(
					InternalTokenHeader,
					tt.providedToken,
				)
			}

			rec := httptest.NewRecorder()

			handler.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf(
					"got status %d, want %d",
					rec.Code,
					tt.wantStatus,
				)
			}

			if nextCalled != tt.wantNext {
				t.Fatalf(
					"nextCalled = %v, want %v",
					nextCalled,
					tt.wantNext,
				)
			}
		})
	}
}
