package middleware

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"marketplace/internal/auth"
)

const (
	HeaderRequestID  = "X-Request-Id"
	maxLoggedBodyLen = 1 << 20 // 1 MiB safety cap
)

var sensitiveKeys = map[string]struct{}{
	"password":      {},
	"refresh_token": {},
	"access_token":  {},
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode  int
	wroteHeader bool
}

func (sr *statusRecorder) WriteHeader(code int) {
	if !sr.wroteHeader {
		sr.statusCode = code
		sr.wroteHeader = true
	}
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Write(b []byte) (int, error) {
	if !sr.wroteHeader {
		sr.WriteHeader(http.StatusOK)
	}
	return sr.ResponseWriter.Write(b)
}

// JSONLogging logs every HTTP request in structured JSON format, sets X-Request-Id,
// attaches a mutable RequestMeta container to context, and masks sensitive fields in mutating request bodies.
func JSONLogging(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now().UTC()
			requestID := uuid.NewString()

			meta := &auth.RequestMeta{RequestID: requestID}
			r = r.WithContext(auth.WithRequestMeta(r.Context(), meta))
			w.Header().Set(HeaderRequestID, requestID)

			var (
				shouldLogBody = r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodDelete
				maskedBody    any
				hasBody       bool
			)
			if shouldLogBody && r.Body != nil {
				rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxLoggedBodyLen))
				_ = r.Body.Close()
				r.Body = io.NopCloser(bytes.NewReader(rawBody))
				if err == nil && len(bytes.TrimSpace(rawBody)) > 0 {
					hasBody = true
					maskedBody = MaskSensitiveJSON(rawBody)
				}
			}

			rec := &statusRecorder{
				ResponseWriter: w,
				statusCode:     http.StatusOK,
			}

			next.ServeHTTP(rec, r)

			durationMs := time.Since(start).Milliseconds()

			endpoint := meta.Endpoint
			if endpoint == "" {
				if rctx := chi.RouteContext(r.Context()); rctx != nil && rctx.RoutePattern() != "" {
					endpoint = rctx.RoutePattern()
				}
			}
			if endpoint == "" {
				endpoint = r.URL.Path
			}

			var userID any = nil
			if meta.Claims != nil {
				userID = meta.Claims.UserID.String()
			}

			attrs := []any{
				slog.String("request_id", requestID),
				slog.String("method", r.Method),
				slog.String("endpoint", endpoint),
				slog.Int("status_code", rec.statusCode),
				slog.Int64("duration_ms", durationMs),
				slog.Any("user_id", userID),
				slog.String("timestamp", start.Format(time.RFC3339Nano)),
			}
			if shouldLogBody && hasBody {
				attrs = append(attrs, slog.Any("request_body", maskedBody))
			}

			logger.Info("http_request", attrs...)
		})
	}
}

// MaskSensitiveJSON parses raw JSON and recursively replaces values of sensitive keys
// (`password`, `refresh_token`, `access_token`) with "***". Invalid JSON is replaced with "[invalid json]".
func MaskSensitiveJSON(raw []byte) any {
	var parsed any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "[invalid json]"
	}
	return maskValue(parsed)
}

func maskValue(v any) any {
	switch val := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, child := range val {
			if _, sensitive := sensitiveKeys[strings.ToLower(k)]; sensitive {
				out[k] = "***"
			} else {
				out[k] = maskValue(child)
			}
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, child := range val {
			out[i] = maskValue(child)
		}
		return out
	default:
		return val
	}
}
