package server

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/cors"

	"fitness-platform/pkg/logger"
	appmetrics "fitness-platform/pkg/metrics"
	"fitness-platform/pkg/middleware"
	"fitness-platform/services/planner/internal/handler"
)

func newRouter(
	plannerHandler *handler.PlannerHandler,
	jwtSecret string,
	internalToken string,
	readinessTimeout time.Duration,
	readinessChecks ...ReadinessCheck,
) *chi.Mux {
	r := chi.NewRouter()

	registry, httpMetrics := appmetrics.NewServiceRegistry()

	r.Use(cors.New(cors.Options{
		AllowedOrigins:   []string{"http://localhost:3001"},
		AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type"},
		AllowCredentials: true,
	}).Handler)

	r.Use(chimiddleware.RequestID)
	r.Use(chimiddleware.RealIP)
	r.Use(middleware.HTTPTracing("planner"))
	r.Use(middleware.HTTPLogging)
	r.Use(middleware.HTTPMetrics(httpMetrics))
	r.Use(chimiddleware.Recoverer)

	r.Get("/health/live", liveHandler)

	r.Get(
		"/health/ready",
		readyHandler(readinessTimeout, readinessChecks...),
	)

	r.Handle(
		"/metrics",
		promhttp.HandlerFor(
			registry,
			promhttp.HandlerOpts{},
		),
	)

	// Внутренние межсервисные маршруты.
	r.Group(func(r chi.Router) {
		r.Use(middleware.InternalTokenAuth(internalToken))

		r.Get("/internal/reminders", plannerHandler.Reminders)
	})

	// Пользовательские маршруты.
	r.Group(func(r chi.Router) {
		r.Use(middleware.JWTAuth(jwtSecret))

		r.Post("/planner/profile", plannerHandler.UpsertProfile)
		r.Get("/planner/profile", plannerHandler.GetProfile)
		r.Get("/planner/exercises", plannerHandler.ListExercises)
		r.Post("/planner/plans", plannerHandler.GeneratePlan)
		r.Get("/planner/plans/current", plannerHandler.GetCurrentPlan)
		r.Get("/planner/next-workout", plannerHandler.GetNextWorkout)
	})

	return r
}

// RunREST запускает HTTP-сервер с chi роутером.
func RunREST(
	addr string,
	plannerHandler *handler.PlannerHandler,
	jwtSecret string,
	internalToken string,
	readinessTimeout time.Duration,
	readinessChecks ...ReadinessCheck,
) (func(context.Context) error, error) {
	if strings.TrimSpace(internalToken) == "" {
		return nil, errors.New("INTERNAL_TOKEN must not be empty")
	}

	r := newRouter(
		plannerHandler,
		jwtSecret,
		internalToken,
		readinessTimeout,
		readinessChecks...,
	)

	srv := &http.Server{
		Addr:         addr,
		Handler:      r,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		logger.Log.Info().
			Str("addr", addr).
			Msg("Planner HTTP server starting")

		if err := srv.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			logger.Log.Fatal().
				Err(err).
				Msg("Planner HTTP server failed")
		}
	}()

	shutdownFunc := func(ctx context.Context) error {
		logger.Log.Info().
			Msg("shutting down Planner HTTP server")

		return srv.Shutdown(ctx)
	}

	return shutdownFunc, nil
}
