package middleware_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"marketplace/internal/auth"
	"marketplace/internal/domain"
	"marketplace/internal/generated"
	"marketplace/internal/middleware"
)

func TestOpenAPIValidationRunsBeforeBusinessLogic(t *testing.T) {
	jwtMgr := auth.NewJWTManager("secret", 15*time.Minute, 24*time.Hour)
	oapiRouter, err := middleware.NewOpenAPIRouter()
	if err != nil {
		t.Fatalf("NewOpenAPIRouter failed: %v", err)
	}

	sellerToken, _, _ := jwtMgr.GenerateAccessToken(uuid.New(), domain.RoleSeller)
	buyerToken, _, _ := jwtMgr.GenerateAccessToken(uuid.New(), domain.RoleUser)

	handlerCalls := 0
	var capturedBody []byte
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalls++
		capturedBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	})

	chain := middleware.AuthAndRBAC(jwtMgr, oapiRouter)(middleware.OpenAPIValidation(oapiRouter)(next))

	t.Run("invalid product fields return 400 VALIDATION_ERROR with exact field details", func(t *testing.T) {
		handlerCalls = 0
		body := `{"name":"","price":-5,"stock":-2,"category":"","status":"BOGUS"}`
		req := httptest.NewRequest(http.MethodPost, "/products", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+sellerToken)

		rec := httptest.NewRecorder()
		chain.ServeHTTP(rec, req)

		if handlerCalls != 0 {
			t.Fatalf("expected business handler NOT to run on validation error, got %d calls", handlerCalls)
		}
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d: %s", rec.Code, rec.Body.String())
		}

		var errResp generated.ErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("unmarshal error response: %v", err)
		}
		if errResp.ErrorCode != generated.VALIDATIONERROR {
			t.Fatalf("expected error_code VALIDATION_ERROR, got %s", errResp.ErrorCode)
		}
		if errResp.Details == nil {
			t.Fatalf("expected structured details")
		}
		rawErrors, ok := (*errResp.Details)["errors"].([]any)
		if !ok || len(rawErrors) < 4 {
			t.Fatalf("expected multiple field errors in details.errors, got %#v", *errResp.Details)
		}
		fields := map[string]bool{}
		for _, item := range rawErrors {
			m := item.(map[string]any)
			fields[m["field"].(string)] = true
		}
		for _, expectedField := range []string{"name", "price", "stock", "category", "status"} {
			if !fields[expectedField] {
				t.Errorf("expected field %q in validation details, got fields=%v", expectedField, fields)
			}
		}
	})

	t.Run("invalid order payload (empty items, bad promo pattern) returns 400 VALIDATION_ERROR", func(t *testing.T) {
		handlerCalls = 0
		body := `{"items":[],"promo_code":"bad"}`
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+buyerToken)

		rec := httptest.NewRecorder()
		chain.ServeHTTP(rec, req)

		if handlerCalls != 0 {
			t.Fatalf("expected 0 handler calls, got %d", handlerCalls)
		}
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d: %s", rec.Code, rec.Body.String())
		}
		var errResp generated.ErrorResponse
		_ = json.Unmarshal(rec.Body.Bytes(), &errResp)
		if errResp.ErrorCode != generated.VALIDATIONERROR {
			t.Fatalf("expected VALIDATION_ERROR, got %s", errResp.ErrorCode)
		}
	})

	t.Run("invalid UUID path parameter returns 400 VALIDATION_ERROR", func(t *testing.T) {
		handlerCalls = 0
		req := httptest.NewRequest(http.MethodGet, "/products/not-a-uuid", nil)
		req.Header.Set("Authorization", "Bearer "+buyerToken)

		rec := httptest.NewRecorder()
		chain.ServeHTTP(rec, req)

		if handlerCalls != 0 || rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 and 0 handler calls, got code=%d calls=%d body=%s", rec.Code, handlerCalls, rec.Body.String())
		}
	})

	t.Run("invalid email format on public /auth/register returns 400 VALIDATION_ERROR", func(t *testing.T) {
		handlerCalls = 0
		req := httptest.NewRequest(http.MethodPost, "/auth/register", strings.NewReader(`{"email":"not-an-email","password":"password123"}`))
		req.Header.Set("Content-Type", "application/json")

		rec := httptest.NewRecorder()
		chain.ServeHTTP(rec, req)

		if handlerCalls != 0 || rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 and 0 handler calls, got code=%d calls=%d body=%s", rec.Code, handlerCalls, rec.Body.String())
		}
	})

	t.Run("invalid query parameters (page, size, status) return 400 VALIDATION_ERROR", func(t *testing.T) {
		handlerCalls = 0
		req := httptest.NewRequest(http.MethodGet, "/products?page=-1&size=101&status=UNKNOWN", nil)
		req.Header.Set("Authorization", "Bearer "+buyerToken)

		rec := httptest.NewRecorder()
		chain.ServeHTTP(rec, req)

		if handlerCalls != 0 || rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 and 0 handler calls, got code=%d calls=%d body=%s", rec.Code, handlerCalls, rec.Body.String())
		}
	})

	t.Run("nested item quantity out of bounds returns 400 with field items[0].quantity", func(t *testing.T) {
		handlerCalls = 0
		body := `{"items":[{"product_id":"` + uuid.NewString() + `","quantity":1000}]}`
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+buyerToken)

		rec := httptest.NewRecorder()
		chain.ServeHTTP(rec, req)

		if handlerCalls != 0 || rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 and 0 handler calls, got code=%d calls=%d body=%s", rec.Code, handlerCalls, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "items[0].quantity") {
			t.Fatalf("expected details to mention items[0].quantity, got %s", rec.Body.String())
		}
	})

	t.Run("description > 4000 chars returns 400 VALIDATION_ERROR", func(t *testing.T) {
		handlerCalls = 0
		longDesc := strings.Repeat("a", 4001)
		body := `{"name":"Item","description":"` + longDesc + `","price":10.0,"stock":1,"category":"cat","status":"ACTIVE"}`
		req := httptest.NewRequest(http.MethodPost, "/products", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+sellerToken)

		rec := httptest.NewRecorder()
		chain.ServeHTTP(rec, req)

		if handlerCalls != 0 || rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 and 0 handler calls, got code=%d calls=%d", rec.Code, handlerCalls)
		}
		if !strings.Contains(rec.Body.String(), "description") {
			t.Fatalf("expected details to mention description, got %s", rec.Body.String())
		}
	})

	t.Run("valid request passes through with intact request body", func(t *testing.T) {
		handlerCalls = 0
		capturedBody = nil
		body := `{"name":"Laptop","price":999.99,"stock":5,"category":"electronics","status":"ACTIVE"}`
		req := httptest.NewRequest(http.MethodPost, "/products", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+sellerToken)

		rec := httptest.NewRecorder()
		chain.ServeHTTP(rec, req)

		if handlerCalls != 1 || rec.Code != http.StatusOK {
			t.Fatalf("expected 200 and 1 handler call, got code=%d calls=%d body=%s", rec.Code, handlerCalls, rec.Body.String())
		}
		if string(capturedBody) != body {
			t.Fatalf("expected body preserved for downstream handler, got %q", string(capturedBody))
		}
	})
}

func TestAuthAndRBACMiddleware(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	jwtMgr := auth.NewJWTManager("secret", 15*time.Minute, 24*time.Hour).WithClock(func() time.Time {
		return now
	})
	authMW, err := middleware.NewAuthAndRBAC(jwtMgr)
	if err != nil {
		t.Fatalf("NewAuthAndRBAC failed: %v", err)
	}

	userID := uuid.New()
	userToken, _, _ := jwtMgr.GenerateAccessToken(userID, domain.RoleUser)
	sellerToken, _, _ := jwtMgr.GenerateAccessToken(uuid.New(), domain.RoleSeller)
	adminToken, _, _ := jwtMgr.GenerateAccessToken(uuid.New(), domain.RoleAdmin)

	// Generate an expired token by shifting clock backwards momentarily.
	expiredMgr := auth.NewJWTManager("secret", 1*time.Minute, 24*time.Hour).WithClock(func() time.Time {
		return now.Add(-10 * time.Minute)
	})
	expiredToken, _, _ := expiredMgr.GenerateAccessToken(userID, domain.RoleUser)

	var seenClaims *auth.Claims
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenClaims, _ = auth.GetClaims(r.Context())
		w.WriteHeader(http.StatusOK)
	})
	handler := authMW(next)

	tests := []struct {
		name       string
		method     string
		path       string
		authHeader string
		wantStatus int
		wantCode   generated.ErrorCode
	}{
		{"public health without token", http.MethodGet, "/health", "", http.StatusOK, ""},
		{"public register without token", http.MethodPost, "/auth/register", "", http.StatusOK, ""},
		{"public login without token", http.MethodPost, "/auth/login", "", http.StatusOK, ""},
		{"public refresh without token", http.MethodPost, "/auth/refresh", "", http.StatusOK, ""},
		{"missing token on protected endpoint", http.MethodGet, "/products", "", http.StatusUnauthorized, generated.TOKENINVALID},
		{"malformed header", http.MethodGet, "/products", "Basic abc", http.StatusUnauthorized, generated.TOKENINVALID},
		{"invalid jwt", http.MethodGet, "/products", "Bearer invalid.token.here", http.StatusUnauthorized, generated.TOKENINVALID},
		{"expired jwt", http.MethodGet, "/products", "Bearer " + expiredToken, http.StatusUnauthorized, generated.TOKENEXPIRED},
		{"USER allowed on GET /products", http.MethodGet, "/products", "Bearer " + userToken, http.StatusOK, ""},
		{"USER forbidden on POST /products", http.MethodPost, "/products", "Bearer " + userToken, http.StatusForbidden, generated.ACCESSDENIED},
		{"SELLER allowed on POST /products", http.MethodPost, "/products", "Bearer " + sellerToken, http.StatusOK, ""},
		{"SELLER forbidden on POST /orders", http.MethodPost, "/orders", "Bearer " + sellerToken, http.StatusForbidden, generated.ACCESSDENIED},
		{"USER allowed on POST /orders", http.MethodPost, "/orders", "Bearer " + userToken, http.StatusOK, ""},
		{"USER forbidden on POST /promo-codes", http.MethodPost, "/promo-codes", "Bearer " + userToken, http.StatusForbidden, generated.ACCESSDENIED},
		{"SELLER allowed on POST /promo-codes", http.MethodPost, "/promo-codes", "Bearer " + sellerToken, http.StatusOK, ""},
		{"USER forbidden on POST /orders/{id}/status", http.MethodPost, "/orders/" + uuid.NewString() + "/status", "Bearer " + userToken, http.StatusForbidden, generated.ACCESSDENIED},
		{"ADMIN allowed on POST /orders/{id}/status", http.MethodPost, "/orders/" + uuid.NewString() + "/status", "Bearer " + adminToken, http.StatusOK, ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			seenClaims = nil
			req := httptest.NewRequest(tc.method, tc.path, nil)
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantCode != "" {
				var errResp generated.ErrorResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
					t.Fatalf("unmarshal error: %v", err)
				}
				if errResp.ErrorCode != tc.wantCode {
					t.Fatalf("error_code = %s, want %s", errResp.ErrorCode, tc.wantCode)
				}
			}
			if tc.wantStatus == http.StatusOK && tc.authHeader != "" && seenClaims == nil {
				t.Fatalf("expected claims attached to context")
			}
		})
	}
}

func TestJSONLoggingAndSensitiveMasking(t *testing.T) {
	jwtMgr := auth.NewJWTManager("secret", 15*time.Minute, 24*time.Hour)
	oapiRouter, err := middleware.NewOpenAPIRouter()
	if err != nil {
		t.Fatalf("NewOpenAPIRouter failed: %v", err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	userID := uuid.New()
	userToken, _, _ := jwtMgr.GenerateAccessToken(userID, domain.RoleUser)

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	chain := middleware.JSONLogging(logger)(middleware.AuthAndRBAC(jwtMgr, oapiRouter)(next))

	t.Run("public POST masks password and logs user_id null plus X-Request-Id", func(t *testing.T) {
		logBuf.Reset()
		body := `{"email":"alice@example.com","password":"SuperSecretPassword!","refresh_token":"tok123","access_token":"acc123"}`
		req := httptest.NewRequest(http.MethodPost, "/auth/register", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		chain.ServeHTTP(rec, req)

		reqID := rec.Header().Get(middleware.HeaderRequestID)
		if reqID == "" {
			t.Fatalf("expected X-Request-Id header")
		}
		if _, err := uuid.Parse(reqID); err != nil {
			t.Fatalf("X-Request-Id is not valid UUID: %q", reqID)
		}

		rawLog := logBuf.String()
		if strings.Contains(rawLog, "SuperSecretPassword!") || strings.Contains(rawLog, "tok123") || strings.Contains(rawLog, "acc123") {
			t.Fatalf("sensitive values leaked into logs: %s", rawLog)
		}

		var entry map[string]any
		if err := json.Unmarshal([]byte(rawLog), &entry); err != nil {
			t.Fatalf("log line is not valid JSON: %v (%s)", err, rawLog)
		}

		if entry["request_id"] != reqID {
			t.Errorf("request_id = %v, want %s", entry["request_id"], reqID)
		}
		if entry["method"] != http.MethodPost {
			t.Errorf("method = %v, want POST", entry["method"])
		}
		if entry["endpoint"] != "/auth/register" {
			t.Errorf("endpoint = %v, want /auth/register", entry["endpoint"])
		}
		if int(entry["status_code"].(float64)) != http.StatusCreated {
			t.Errorf("status_code = %v, want 201", entry["status_code"])
		}
		if _, hasDuration := entry["duration_ms"]; !hasDuration {
			t.Errorf("missing duration_ms")
		}
		uidVal, hasUserID := entry["user_id"]
		if !hasUserID || uidVal != nil {
			t.Errorf("expected user_id=null for unauthenticated request, got has=%v val=%v", hasUserID, uidVal)
		}
		ts, ok := entry["timestamp"].(string)
		if !ok {
			t.Fatalf("missing timestamp")
		}
		if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
			t.Errorf("timestamp is not ISO 8601: %q", ts)
		}

		rb, ok := entry["request_body"].(map[string]any)
		if !ok {
			t.Fatalf("expected request_body map in log, got %#v", entry["request_body"])
		}
		if rb["email"] != "alice@example.com" {
			t.Errorf("email = %v, want alice@example.com", rb["email"])
		}
		for _, k := range []string{"password", "refresh_token", "access_token"} {
			if rb[k] != "***" {
				t.Errorf("%s = %v, want ***", k, rb[k])
			}
		}
	})

	t.Run("authenticated 403 ACCESS_DENIED still logs user_id and template endpoint", func(t *testing.T) {
		logBuf.Reset()
		req := httptest.NewRequest(http.MethodDelete, "/products/"+uuid.NewString(), nil)
		req.Header.Set("Authorization", "Bearer "+userToken)
		rec := httptest.NewRecorder()

		chain.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403, got %d", rec.Code)
		}
		var entry map[string]any
		if err := json.Unmarshal(logBuf.Bytes(), &entry); err != nil {
			t.Fatalf("invalid JSON log: %v", err)
		}
		if entry["user_id"] != userID.String() {
			t.Errorf("user_id = %v, want %s", entry["user_id"], userID.String())
		}
		if entry["endpoint"] != "/products/{id}" {
			t.Errorf("endpoint = %v, want /products/{id}", entry["endpoint"])
		}
		if int(entry["status_code"].(float64)) != http.StatusForbidden {
			t.Errorf("status_code = %v, want 403", entry["status_code"])
		}
	})

	t.Run("malformed JSON body never leaks raw password", func(t *testing.T) {
		logBuf.Reset()
		req := httptest.NewRequest(http.MethodPost, "/auth/login", strings.NewReader(`{"password":"LeakedPassword"`))
		rec := httptest.NewRecorder()

		chain.ServeHTTP(rec, req)

		if strings.Contains(logBuf.String(), "LeakedPassword") {
			t.Fatalf("raw malformed body leaked password: %s", logBuf.String())
		}
	})
}
