package auth_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"marketplace/internal/auth"
	"marketplace/internal/domain"
	"marketplace/internal/generated"
)

func TestJWTManagerAccessAndRefreshLifecycle(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	mgr := auth.NewJWTManager("test-secret-key", 15*time.Minute, 7*24*time.Hour).WithClock(func() time.Time {
		return now
	})

	uid := uuid.New()
	accessTok, _, err := mgr.GenerateAccessToken(uid, domain.RoleSeller)
	if err != nil {
		t.Fatalf("GenerateAccessToken failed: %v", err)
	}
	refreshTok, _, err := mgr.GenerateRefreshToken(uid, domain.RoleSeller)
	if err != nil {
		t.Fatalf("GenerateRefreshToken failed: %v", err)
	}

	// Valid access token parses cleanly.
	claims, err := mgr.ParseAccessToken(accessTok)
	if err != nil {
		t.Fatalf("ParseAccessToken failed: %v", err)
	}
	if claims.UserID != uid || claims.Role != domain.RoleSeller {
		t.Fatalf("unexpected claims: %+v", claims)
	}

	// Valid refresh token parses cleanly.
	refClaims, err := mgr.ParseRefreshToken(refreshTok)
	if err != nil {
		t.Fatalf("ParseRefreshToken failed: %v", err)
	}
	if refClaims.UserID != uid || refClaims.Role != domain.RoleSeller {
		t.Fatalf("unexpected refresh claims: %+v", refClaims)
	}

	// Refresh token rejected as access token -> TOKEN_INVALID (401).
	_, err = mgr.ParseAccessToken(refreshTok)
	assertAppErr(t, err, http.StatusUnauthorized, generated.TOKENINVALID)

	// Access token rejected as refresh token -> REFRESH_TOKEN_INVALID (401).
	_, err = mgr.ParseRefreshToken(accessTok)
	assertAppErr(t, err, http.StatusUnauthorized, generated.REFRESHTOKENINVALID)

	// Malformed / wrong-secret tokens -> TOKEN_INVALID (401).
	_, err = mgr.ParseAccessToken("not.a.jwt")
	assertAppErr(t, err, http.StatusUnauthorized, generated.TOKENINVALID)

	otherMgr := auth.NewJWTManager("different-secret", 15*time.Minute, 7*24*time.Hour).WithClock(func() time.Time {
		return now
	})
	_, err = otherMgr.ParseAccessToken(accessTok)
	assertAppErr(t, err, http.StatusUnauthorized, generated.TOKENINVALID)

	// Advance clock past access TTL (20m) -> TOKEN_EXPIRED (401), while refresh still valid.
	now = now.Add(20 * time.Minute)
	_, err = mgr.ParseAccessToken(accessTok)
	assertAppErr(t, err, http.StatusUnauthorized, generated.TOKENEXPIRED)

	if _, err := mgr.ParseRefreshToken(refreshTok); err != nil {
		t.Fatalf("refresh token should still be valid at +20m: %v", err)
	}

	// Advance clock past refresh TTL (+8 days) -> REFRESH_TOKEN_INVALID (401).
	now = now.Add(8 * 24 * time.Hour)
	_, err = mgr.ParseRefreshToken(refreshTok)
	assertAppErr(t, err, http.StatusUnauthorized, generated.REFRESHTOKENINVALID)

	// Deterministic 64-hex SHA-256 hash.
	h1 := auth.HashRefreshToken(refreshTok)
	h2 := auth.HashRefreshToken(refreshTok)
	if len(h1) != 64 || h1 != h2 {
		t.Fatalf("unexpected refresh token hash: %q", h1)
	}
}

func TestRBACMatrix(t *testing.T) {
	type expectation struct {
		opID   string
		user   bool
		seller bool
		admin  bool
	}

	matrix := []expectation{
		// Products
		{"listProducts", true, true, true},
		{"getProductById", true, true, true},
		{"createProduct", false, true, true},
		{"updateProduct", false, true, true},
		{"deleteProduct", false, true, true},

		// Orders (SELLER forbidden on all order endpoints)
		{"createOrder", true, false, true},
		{"getOrderById", true, false, true},
		{"updateOrder", true, false, true},
		{"cancelOrder", true, false, true},
		{"transitionOrderStatus", false, false, true},

		// Promo codes
		{"createPromoCode", false, true, true},

		// Unknown operation defaults to deny
		{"unknownOperation", false, false, false},
	}

	for _, row := range matrix {
		if got := auth.IsOperationAllowed(row.opID, domain.RoleUser); got != row.user {
			t.Errorf("IsOperationAllowed(%s, USER) = %v, want %v", row.opID, got, row.user)
		}
		if got := auth.IsOperationAllowed(row.opID, domain.RoleSeller); got != row.seller {
			t.Errorf("IsOperationAllowed(%s, SELLER) = %v, want %v", row.opID, got, row.seller)
		}
		if got := auth.IsOperationAllowed(row.opID, domain.RoleAdmin); got != row.admin {
			t.Errorf("IsOperationAllowed(%s, ADMIN) = %v, want %v", row.opID, got, row.admin)
		}
	}

	// Verify PascalCase IDs produced by oapi-codegen embedded spec match identically.
	if !auth.IsOperationAllowed("CreateProduct", domain.RoleSeller) || auth.IsOperationAllowed("CreateProduct", domain.RoleUser) {
		t.Fatalf("expected PascalCase CreateProduct RBAC matching to work")
	}
	if !auth.IsOperationAllowed("TransitionOrderStatus", domain.RoleAdmin) || auth.IsOperationAllowed("TransitionOrderStatus", domain.RoleSeller) {
		t.Fatalf("expected PascalCase TransitionOrderStatus RBAC matching to work")
	}
}

func assertAppErr(t *testing.T, err error, wantStatus int, wantCode generated.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error %s (%d), got nil", wantCode, wantStatus)
	}
	appErr, ok := domain.AsAppError(err)
	if !ok {
		t.Fatalf("expected *domain.AppError, got %T: %v", err, err)
	}
	if appErr.HTTPStatus != wantStatus || appErr.Code != wantCode {
		t.Fatalf("got (%d, %s), want (%d, %s)", appErr.HTTPStatus, appErr.Code, wantStatus, wantCode)
	}
}
