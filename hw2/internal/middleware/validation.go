package middleware

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/mail"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"
	"github.com/getkin/kin-openapi/routers/gorillamux"
	"github.com/google/uuid"

	"marketplace/internal/auth"
	"marketplace/internal/domain"
	"marketplace/internal/generated"
)

var (
	registerFormatsOnce sync.Once
	missingPropRe       = regexp.MustCompile(`property "([^"]+)" is missing`)
)

type matchedRouteKey struct{}

type matchedRoute struct {
	route      *routers.Route
	pathParams map[string]string
}

func registerOpenAPIFormats() {
	registerFormatsOnce.Do(func() {
		openapi3.DefineStringFormatValidator("uuid", openapi3.NewCallbackValidator(func(v string) error {
			if _, err := uuid.Parse(v); err != nil {
				return errors.New("must be a valid UUID")
			}
			return nil
		}))
		openapi3.DefineStringFormatValidator("email", openapi3.NewCallbackValidator(func(v string) error {
			addr, err := mail.ParseAddress(v)
			if err != nil || addr.Address != v || !strings.Contains(v, "@") {
				return errors.New("must be a valid email address")
			}
			parts := strings.Split(v, "@")
			if len(parts) != 2 || parts[0] == "" || !strings.Contains(parts[1], ".") || strings.HasPrefix(parts[1], ".") || strings.HasSuffix(parts[1], ".") {
				return errors.New("must be a valid email address")
			}
			return nil
		}))
	})
}

// NewOpenAPIRouter loads the embedded OpenAPI 3.0.3 spec, registers custom string format
// validators (`uuid`, `email`), and builds a kin-openapi route matcher shared between
// auth/RBAC and request validation middleware.
func NewOpenAPIRouter() (routers.Router, error) {
	registerOpenAPIFormats()

	swagger, err := generated.GetSwagger()
	if err != nil {
		return nil, fmt.Errorf("load embedded openapi spec: %w", err)
	}
	// Clear server URLs so route matching works regardless of Host header (Docker, localhost, httptest).
	swagger.Servers = nil

	oapiRouter, err := gorillamux.NewRouter(swagger)
	if err != nil {
		return nil, fmt.Errorf("create openapi router: %w", err)
	}
	return oapiRouter, nil
}

// WriteErrorResponse serializes a domain.AppError using the generated OpenAPI ErrorResponse DTO.
func WriteErrorResponse(w http.ResponseWriter, appErr *domain.AppError) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(appErr.HTTPStatus)
	_ = json.NewEncoder(w).Encode(appErr.ToErrorResponse())
}

func resolveOpenAPIRoute(r *http.Request, oapiRouter routers.Router) (*http.Request, *routers.Route, map[string]string, *domain.AppError) {
	if cached, ok := r.Context().Value(matchedRouteKey{}).(matchedRoute); ok && cached.route != nil {
		return r, cached.route, cached.pathParams, nil
	}

	route, pathParams, err := oapiRouter.FindRoute(r)
	if err != nil {
		if errors.Is(err, routers.ErrMethodNotAllowed) {
			return r, nil, nil, &domain.AppError{
				HTTPStatus: http.StatusMethodNotAllowed,
				Code:       generated.VALIDATIONERROR,
				Message:    "method not allowed",
			}
		}
		return r, nil, nil, &domain.AppError{
			HTTPStatus: http.StatusNotFound,
			Code:       generated.VALIDATIONERROR,
			Message:    "endpoint not found",
		}
	}

	ctx := r.Context()
	meta := auth.GetRequestMeta(ctx)
	if meta == nil {
		meta = &auth.RequestMeta{}
		ctx = auth.WithRequestMeta(ctx, meta)
	}
	meta.Endpoint = route.Path
	ctx = context.WithValue(ctx, matchedRouteKey{}, matchedRoute{
		route:      route,
		pathParams: pathParams,
	})
	return r.WithContext(ctx), route, pathParams, nil
}

// NewOpenAPIValidation builds standalone OpenAPI request validation middleware.
func NewOpenAPIValidation() (func(http.Handler) http.Handler, error) {
	oapiRouter, err := NewOpenAPIRouter()
	if err != nil {
		return nil, err
	}
	return OpenAPIValidation(oapiRouter), nil
}

// OpenAPIValidation validates path params, query params, headers, and JSON request bodies
// against the embedded OpenAPI 3.0.3 spec BEFORE handlers or business logic run,
// returning HTTP 400 with `error_code: "VALIDATION_ERROR"` and structured field-level `details`.
func OpenAPIValidation(oapiRouter routers.Router) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqWithRoute, route, pathParams, appErr := resolveOpenAPIRoute(r, oapiRouter)
			if appErr != nil {
				WriteErrorResponse(w, appErr)
				return
			}
			r = reqWithRoute

			input := &openapi3filter.RequestValidationInput{
				Request:    r,
				PathParams: pathParams,
				Route:      route,
				Options: &openapi3filter.Options{
					MultiError:         true,
					AuthenticationFunc: openapi3filter.NoopAuthenticationFunc,
				},
			}
			if err := openapi3filter.ValidateRequest(r.Context(), input); err != nil {
				fieldErrors := extractValidationErrors(err)
				WriteErrorResponse(w, domain.ErrValidation("request validation failed", map[string]any{
					"errors": fieldErrors,
				}))
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

// OpenAPIAuthAndValidation composes AuthAndRBAC followed by OpenAPIValidation
// sharing a single compiled OpenAPI router.
func OpenAPIAuthAndValidation(jwtMgr *auth.JWTManager) (func(http.Handler) http.Handler, error) {
	oapiRouter, err := NewOpenAPIRouter()
	if err != nil {
		return nil, err
	}
	authMW := AuthAndRBAC(jwtMgr, oapiRouter)
	valMW := OpenAPIValidation(oapiRouter)
	return func(next http.Handler) http.Handler {
		return authMW(valMW(next))
	}, nil
}

// ValidateContextClaims is a helper used inside handlers to retrieve authenticated claims safely.
func ValidateContextClaims(ctx context.Context) (*auth.Claims, *domain.AppError) {
	claims, ok := auth.GetClaims(ctx)
	if !ok {
		return nil, domain.ErrTokenInvalid("missing authenticated user context")
	}
	return claims, nil
}

func extractValidationErrors(err error) []map[string]any {
	var out []map[string]any
	collectValidationErrors(err, "", &out)
	if len(out) == 0 {
		out = append(out, map[string]any{
			"field":  "request",
			"reason": err.Error(),
		})
	}
	return out
}

func collectValidationErrors(err error, defaultField string, out *[]map[string]any) {
	if err == nil {
		return
	}

	switch e := err.(type) {
	case openapi3.MultiError:
		for _, sub := range e {
			collectValidationErrors(sub, defaultField, out)
		}
		return

	case *openapi3filter.RequestError:
		field := defaultField
		if e.Parameter != nil {
			field = e.Parameter.Name
		} else if e.RequestBody != nil && field == "" {
			field = "body"
		}
		if e.Err != nil {
			before := len(*out)
			collectValidationErrors(e.Err, field, out)
			if len(*out) > before {
				return
			}
		}
		reason := e.Reason
		if reason == "" {
			reason = e.Error()
		}
		if field == "" {
			field = "request"
		}
		*out = append(*out, map[string]any{
			"field":  field,
			"reason": reason,
		})
		return

	case *openapi3filter.ParseError:
		field := defaultField
		if field == "" {
			field = "body"
		}
		if e.Cause != nil {
			var syntaxErr *json.SyntaxError
			if errors.As(e.Cause, &syntaxErr) {
				*out = append(*out, map[string]any{
					"field":  field,
					"reason": fmt.Sprintf("invalid JSON syntax: %s", syntaxErr.Error()),
				})
				return
			}
			var typeErr *json.UnmarshalTypeError
			if errors.As(e.Cause, &typeErr) {
				f := typeErr.Field
				if f == "" {
					f = field
				}
				*out = append(*out, map[string]any{
					"field":  f,
					"reason": fmt.Sprintf("expected type %s but got %s", typeErr.Type.String(), typeErr.Value),
				})
				return
			}
		}
		reason := e.Reason
		if reason == "" {
			reason = e.Error()
		}
		*out = append(*out, map[string]any{
			"field":  field,
			"reason": reason,
		})
		return

	case *openapi3.SchemaError:
		field := formatJSONPointer(e.JSONPointer())
		if field == "" {
			if m := missingPropRe.FindStringSubmatch(e.Reason); len(m) == 2 {
				field = m[1]
			}
		}
		if field == "" {
			field = defaultField
		}
		if field == "" {
			field = "body"
		}
		reason := e.Reason
		if reason == "" {
			reason = e.Error()
		}
		*out = append(*out, map[string]any{
			"field":  field,
			"reason": reason,
		})
		return
	}

	if unwrapped := errors.Unwrap(err); unwrapped != nil {
		before := len(*out)
		collectValidationErrors(unwrapped, defaultField, out)
		if len(*out) > before {
			return
		}
	}

	field := defaultField
	if field == "" {
		field = "request"
	}
	*out = append(*out, map[string]any{
		"field":  field,
		"reason": err.Error(),
	})
}

func formatJSONPointer(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	var b strings.Builder
	for i, part := range parts {
		if _, err := strconv.Atoi(part); err == nil {
			b.WriteByte('[')
			b.WriteString(part)
			b.WriteByte(']')
			continue
		}
		if i > 0 {
			b.WriteByte('.')
		}
		b.WriteString(part)
	}
	return b.String()
}
