package handler

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"soa-hw3/services/booking-service/internal/grpcclient"
	"soa-hw3/services/booking-service/internal/model"
	"soa-hw3/services/booking-service/internal/service"
)

type CircuitStateProvider interface {
	State() grpcclient.CircuitState
}

type HTTPHandler struct {
	svc    *service.BookingService
	cb     CircuitStateProvider
	logger *slog.Logger
}

func NewHTTPHandler(svc *service.BookingService, cb CircuitStateProvider, logger *slog.Logger) *HTTPHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &HTTPHandler{
		svc:    svc,
		cb:     cb,
		logger: logger,
	}
}

func (h *HTTPHandler) Router() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.Recoverer)
	r.Use(h.loggingMiddleware)

	r.Get("/health", h.handleHealth)
	r.Get("/flights", h.handleSearchFlights)
	r.Get("/flights/{id}", h.handleGetFlight)
	r.Patch("/flights/{id}", h.handleUpdateFlight)

	r.Post("/bookings", h.handleCreateBooking)
	r.Get("/bookings", h.handleListBookings)
	r.Get("/bookings/{id}", h.handleGetBooking)
	r.Post("/bookings/{id}/cancel", h.handleCancelBooking)

	return r
}

func (h *HTTPHandler) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := h.svc.PingDB(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status":  "unhealthy",
			"service": "booking-service",
			"error":   err.Error(),
		})
		return
	}

	cbState := "UNKNOWN"
	if h.cb != nil {
		cbState = string(h.cb.State())
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":                "ok",
		"service":               "booking-service",
		"circuit_breaker_state": cbState,
	})
}

func (h *HTTPHandler) handleSearchFlights(w http.ResponseWriter, r *http.Request) {
	origin := strings.TrimSpace(r.URL.Query().Get("origin"))
	destination := strings.TrimSpace(r.URL.Query().Get("destination"))
	if origin == "" || destination == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "query parameters origin and destination are required")
		return
	}

	var datePtr *time.Time
	if rawDate := strings.TrimSpace(r.URL.Query().Get("date")); rawDate != "" {
		parsed, err := time.Parse("2006-01-02", rawDate)
		if err != nil {
			writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "date must be in YYYY-MM-DD format")
			return
		}
		datePtr = &parsed
	}

	flights, err := h.svc.SearchFlights(r.Context(), origin, destination, datePtr)
	if err != nil {
		h.handleError(w, err)
		return
	}
	if flights == nil {
		flights = []model.FlightView{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"flights": flights})
}

func (h *HTTPHandler) handleGetFlight(w http.ResponseWriter, r *http.Request) {
	flightID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "flight id must be a valid UUID")
		return
	}

	flight, err := h.svc.GetFlight(r.Context(), flightID)
	if err != nil {
		h.handleError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, flight)
}

type updateFlightRequest struct {
	PriceMinor *int64  `json:"price_minor"`
	Status     *string `json:"status"`
}

func (h *HTTPHandler) handleUpdateFlight(w http.ResponseWriter, r *http.Request) {
	flightID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "flight id must be a valid UUID")
		return
	}

	var req updateFlightRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", "invalid request body")
		return
	}

	updated, err := h.svc.UpdateFlight(r.Context(), flightID, model.UpdateFlightInput{
		PriceMinor: req.PriceMinor,
		Status:     req.Status,
	})
	if err != nil {
		h.handleError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

type createBookingRequest struct {
	UserID         string `json:"user_id"`
	FlightID       string `json:"flight_id"`
	PassengerName  string `json:"passenger_name"`
	PassengerEmail string `json:"passenger_email"`
	SeatCount      int32  `json:"seat_count"`
}

func (h *HTTPHandler) handleCreateBooking(w http.ResponseWriter, r *http.Request) {
	var req createBookingRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", "invalid request body")
		return
	}

	flightID, err := uuid.Parse(strings.TrimSpace(req.FlightID))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "flight_id must be a valid UUID")
		return
	}

	created, err := h.svc.CreateBooking(r.Context(), model.CreateBookingInput{
		UserID:         req.UserID,
		FlightID:       flightID,
		PassengerName:  req.PassengerName,
		PassengerEmail: req.PassengerEmail,
		SeatCount:      req.SeatCount,
	})
	if err != nil {
		h.handleError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (h *HTTPHandler) handleGetBooking(w http.ResponseWriter, r *http.Request) {
	bookingID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "booking id must be a valid UUID")
		return
	}

	booking, err := h.svc.GetBooking(r.Context(), bookingID)
	if err != nil {
		h.handleError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, booking)
}

func (h *HTTPHandler) handleListBookings(w http.ResponseWriter, r *http.Request) {
	userID := strings.TrimSpace(r.URL.Query().Get("user_id"))
	if userID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "query parameter user_id is required")
		return
	}

	bookings, err := h.svc.ListBookings(r.Context(), userID)
	if err != nil {
		h.handleError(w, err)
		return
	}
	if bookings == nil {
		bookings = []model.Booking{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"bookings": bookings})
}

func (h *HTTPHandler) handleCancelBooking(w http.ResponseWriter, r *http.Request) {
	bookingID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "booking id must be a valid UUID")
		return
	}

	cancelled, err := h.svc.CancelBooking(r.Context(), bookingID)
	if err != nil {
		h.handleError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, cancelled)
}

func (h *HTTPHandler) handleError(w http.ResponseWriter, err error) {
	if errors.Is(err, grpcclient.ErrCircuitOpen) {
		writeError(w, http.StatusServiceUnavailable, "CIRCUIT_BREAKER_OPEN", err.Error())
		return
	}
	if errors.Is(err, model.ErrInvalidInput) {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	if errors.Is(err, model.ErrNotFound) {
		writeError(w, http.StatusNotFound, "NOT_FOUND", err.Error())
		return
	}
	if errors.Is(err, model.ErrAlreadyCancelled) {
		writeError(w, http.StatusConflict, "ALREADY_CANCELLED", err.Error())
		return
	}

	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.InvalidArgument:
			writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", st.Message())
		case codes.NotFound:
			writeError(w, http.StatusNotFound, "NOT_FOUND", st.Message())
		case codes.ResourceExhausted:
			writeError(w, http.StatusConflict, "INSUFFICIENT_SEATS", st.Message())
		case codes.FailedPrecondition:
			writeError(w, http.StatusConflict, "FAILED_PRECONDITION", st.Message())
		case codes.Unavailable, codes.DeadlineExceeded:
			writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", st.Message())
		case codes.Unauthenticated, codes.PermissionDenied:
			writeError(w, http.StatusBadGateway, "UPSTREAM_AUTH_ERROR", st.Message())
		default:
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", st.Message())
		}
		return
	}

	h.logger.Error("unhandled_http_error", "error", err)
	writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
}

func (h *HTTPHandler) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)
		h.logger.Info("http_request",
			"method", r.Method,
			"path", r.URL.Path,
			"query", r.URL.RawQuery,
			"status", ww.Status(),
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func writeJSON(w http.ResponseWriter, statusCode int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, statusCode int, code, message string) {
	writeJSON(w, statusCode, map[string]string{
		"code":  code,
		"error": message,
	})
}
