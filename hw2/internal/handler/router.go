package handler

import (
	"fmt"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"

	"marketplace/internal/auth"
	"marketplace/internal/domain"
	"marketplace/internal/generated"
	"marketplace/internal/middleware"
)

// NewRouter builds the complete Chi HTTP handler with the middleware pipeline:
// JSONLogging -> JSONRecoverer -> AuthAndRBAC -> OpenAPIValidation -> StrictServer.
func NewRouter(
	server generated.StrictServerInterface,
	jwtMgr *auth.JWTManager,
	logger *slog.Logger,
) (http.Handler, error) {
	if logger == nil {
		logger = slog.Default()
	}

	oapiRouter, err := middleware.NewOpenAPIRouter()
	if err != nil {
		return nil, fmt.Errorf("init openapi router: %w", err)
	}

	r := chi.NewRouter()
	r.Use(middleware.JSONLogging(logger))
	r.Use(jsonRecoverer(logger))
	r.Use(middleware.AuthAndRBAC(jwtMgr, oapiRouter))
	r.Use(middleware.OpenAPIValidation(oapiRouter))

	strictHandler := generated.NewStrictHandlerWithOptions(server, nil, generated.StrictHTTPServerOptions{
		RequestErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, err error) {
			middleware.WriteErrorResponse(w, domain.ErrValidation("request validation failed", map[string]any{
				"errors": []map[string]any{
					{
						"field":  "request",
						"reason": err.Error(),
					},
				},
			}))
		},
		ResponseErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, err error) {
			if appErr, ok := domain.AsAppError(err); ok {
				if appErr.HTTPStatus >= http.StatusInternalServerError {
					logger.Error("internal_error", slog.String("error", appErr.Error()))
				}
				middleware.WriteErrorResponse(w, appErr)
				return
			}
			logger.Error("unhandled_error", slog.String("error", err.Error()))
			middleware.WriteErrorResponse(w, domain.ErrInternal(err))
		},
	})

	generated.HandlerWithOptions(strictHandler, generated.ChiServerOptions{
		BaseRouter: r,
		ErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, err error) {
			middleware.WriteErrorResponse(w, domain.ErrValidation("request validation failed", map[string]any{
				"errors": []map[string]any{
					{
						"field":  "request",
						"reason": err.Error(),
					},
				},
			}))
		},
	})

	return r, nil
}

func jsonRecoverer(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if rec := recover(); rec != nil {
					logger.Error("panic_recovered", slog.Any("panic", rec))
					middleware.WriteErrorResponse(w, domain.ErrInternal(fmt.Errorf("panic: %v", rec)))
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}
