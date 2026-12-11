package middleware

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/getkin/kin-openapi/routers"

	"marketplace/internal/auth"
	"marketplace/internal/domain"
)

// NewAuthAndRBAC builds standalone JWT authentication + static RBAC middleware
// backed by the embedded OpenAPI 3.0.3 specification.
func NewAuthAndRBAC(jwtMgr *auth.JWTManager) (func(http.Handler) http.Handler, error) {
	oapiRouter, err := NewOpenAPIRouter()
	if err != nil {
		return nil, fmt.Errorf("init openapi router for auth middleware: %w", err)
	}
	return AuthAndRBAC(jwtMgr, oapiRouter), nil
}

// AuthAndRBAC enforces Bearer JWT authentication and static role-based access control
// for every OpenAPI operation that requires BearerAuth:
//   - Public endpoints (`GET /health`, `POST /auth/*`, where OpenAPI `security: []`) bypass auth.
//   - Protected endpoints validate the Bearer access token, distinguishing `TOKEN_EXPIRED` (401)
//     from `TOKEN_INVALID` (401).
//   - Authenticated claims (`UserID`, `Role`) are attached to context immediately so the outer
//     JSON logging middleware records `user_id` even on 403/400 responses.
//   - Static RBAC checks the OpenAPI `operationId` against the role matrix (`USER`, `SELLER`, `ADMIN`)
//     and returns 403 `ACCESS_DENIED` when a role is not permitted.
func AuthAndRBAC(jwtMgr *auth.JWTManager, oapiRouter routers.Router) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqWithRoute, route, _, appErr := resolveOpenAPIRoute(r, oapiRouter)
			if appErr != nil {
				WriteErrorResponse(w, appErr)
				return
			}
			r = reqWithRoute

			if !requiresBearerAuth(route) {
				next.ServeHTTP(w, r)
				return
			}

			tokenStr, appErr := extractBearerToken(r)
			if appErr != nil {
				WriteErrorResponse(w, appErr)
				return
			}

			claims, err := jwtMgr.ParseAccessToken(tokenStr)
			if err != nil {
				if parsedErr, ok := domain.AsAppError(err); ok {
					WriteErrorResponse(w, parsedErr)
					return
				}
				WriteErrorResponse(w, domain.ErrTokenInvalid("invalid access token"))
				return
			}

			// Attach claims BEFORE RBAC so structured access logs capture user_id on 403 as well.
			r = r.WithContext(auth.WithClaims(r.Context(), claims))

			operationID := ""
			if route.Operation != nil {
				operationID = route.Operation.OperationID
			}
			if !auth.IsOperationAllowed(operationID, claims.Role) {
				WriteErrorResponse(w, domain.ErrAccessDenied("insufficient role permissions for this endpoint"))
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

func requiresBearerAuth(route *routers.Route) bool {
	if route == nil || route.Operation == nil {
		return false
	}
	security := route.Operation.Security
	if security == nil {
		security = &route.Spec.Security
	}
	return security != nil && len(*security) > 0
}

func extractBearerToken(r *http.Request) (string, *domain.AppError) {
	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if authHeader == "" {
		return "", domain.ErrTokenInvalid("missing authorization header")
	}

	parts := strings.SplitN(authHeader, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || strings.TrimSpace(parts[1]) == "" {
		return "", domain.ErrTokenInvalid("invalid authorization header format")
	}
	return strings.TrimSpace(parts[1]), nil
}
