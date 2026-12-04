package middleware

import (
	"crypto/subtle"
	"net/http"
)

const InternalTokenHeader = "X-Internal-Token"

func InternalTokenAuth(expectedToken string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			providedToken := r.Header.Get(InternalTokenHeader)

			if expectedToken == "" ||
				providedToken == "" ||
				subtle.ConstantTimeCompare([]byte(providedToken),
					[]byte(expectedToken)) != 1 {
				writeUnauthorized(w, "missing or invalid token")
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
