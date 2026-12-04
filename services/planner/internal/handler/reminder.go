package handler

import (
	"net/http"
	"time"

	"fitness-platform/pkg/logger"
)

// Reminders возвращает предстоящие тренировки.
// Авторизация выполняется на уровне HTTP middleware.
func (h *PlannerHandler) Reminders(
	w http.ResponseWriter,
	r *http.Request,
) {
	now := time.Now()

	reminders, err := h.plannerService.GetUpcomingWorkouts(
		r.Context(),
		now,
		now.Add(24*time.Hour),
	)
	if err != nil {
		logger.FromContext(r.Context()).
			Error().
			Err(err).
			Msg("failed to get upcoming workouts")

		writeError(
			w,
			http.StatusInternalServerError,
			"internal server error",
		)
		return
	}

	writeJSON(w, http.StatusOK, reminders)
}
