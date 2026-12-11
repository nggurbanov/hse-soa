package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"marketplace/internal/domain"
)

const (
	tokenTypeAccess  = "access"
	tokenTypeRefresh = "refresh"
)

// Claims holds authenticated caller identity extracted from a validated JWT.
type Claims struct {
	UserID uuid.UUID
	Role   domain.UserRole
}

type jwtClaims struct {
	Role      string `json:"role"`
	TokenType string `json:"type"`
	jwt.RegisteredClaims
}

// RequestMeta is a mutable request-scoped container created by logging middleware
// so auth middleware / OpenAPI security validators can propagate Claims and UserID
// both downstream to handlers and back up to the structured JSON access logger.
type RequestMeta struct {
	RequestID string
	Endpoint  string
	Claims    *Claims
}

type requestMetaKey struct{}

// WithRequestMeta attaches a mutable RequestMeta container to ctx.
func WithRequestMeta(ctx context.Context, meta *RequestMeta) context.Context {
	return context.WithValue(ctx, requestMetaKey{}, meta)
}

// GetRequestMeta retrieves RequestMeta from ctx, or nil if absent.
func GetRequestMeta(ctx context.Context) *RequestMeta {
	meta, _ := ctx.Value(requestMetaKey{}).(*RequestMeta)
	return meta
}

// WithClaims stores auth claims into ctx (updating RequestMeta if present, or creating one).
func WithClaims(ctx context.Context, claims *Claims) context.Context {
	if meta := GetRequestMeta(ctx); meta != nil {
		meta.Claims = claims
		return ctx
	}
	return WithRequestMeta(ctx, &RequestMeta{Claims: claims})
}

// GetClaims returns the authenticated user's Claims from ctx.
func GetClaims(ctx context.Context) (*Claims, bool) {
	meta := GetRequestMeta(ctx)
	if meta == nil || meta.Claims == nil {
		return nil, false
	}
	return meta.Claims, true
}

// JWTManager handles signing, parsing, and hashing access and refresh tokens.
type JWTManager struct {
	secret     []byte
	accessTTL  time.Duration
	refreshTTL time.Duration
	now        func() time.Time
}

func NewJWTManager(secret string, accessTTL, refreshTTL time.Duration) *JWTManager {
	return &JWTManager{
		secret:     []byte(secret),
		accessTTL:  accessTTL,
		refreshTTL: refreshTTL,
		now:        time.Now,
	}
}

// WithClock overrides the clock used for signing and validation (useful for tests).
func (m *JWTManager) WithClock(now func() time.Time) *JWTManager {
	m.now = now
	return m
}

func (m *JWTManager) AccessTTL() time.Duration {
	return m.accessTTL
}

func (m *JWTManager) RefreshTTL() time.Duration {
	return m.refreshTTL
}

func (m *JWTManager) GenerateAccessToken(userID uuid.UUID, role domain.UserRole) (string, time.Time, error) {
	now := m.now().UTC()
	exp := now.Add(m.accessTTL)
	claims := jwtClaims{
		Role:      string(role),
		TokenType: tokenTypeAccess,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   userID.String(),
			ID:        uuid.NewString(),
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(exp),
		},
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := tok.SignedString(m.secret)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign access token: %w", err)
	}
	return signed, exp, nil
}

func (m *JWTManager) GenerateRefreshToken(userID uuid.UUID, role domain.UserRole) (string, time.Time, error) {
	now := m.now().UTC()
	exp := now.Add(m.refreshTTL)
	claims := jwtClaims{
		Role:      string(role),
		TokenType: tokenTypeRefresh,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   userID.String(),
			ID:        uuid.NewString(),
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(exp),
		},
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := tok.SignedString(m.secret)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("sign refresh token: %w", err)
	}
	return signed, exp, nil
}

func (m *JWTManager) ParseAccessToken(tokenStr string) (*Claims, error) {
	parsed, err := m.parse(tokenStr)
	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return nil, domain.ErrTokenExpired()
		}
		return nil, domain.ErrTokenInvalid("invalid access token")
	}
	if parsed.TokenType != tokenTypeAccess {
		return nil, domain.ErrTokenInvalid("token is not an access token")
	}
	return extractClaims(parsed, false)
}

func (m *JWTManager) ParseRefreshToken(tokenStr string) (*Claims, error) {
	parsed, err := m.parse(tokenStr)
	if err != nil {
		return nil, domain.ErrRefreshTokenInvalid("invalid or expired refresh token")
	}
	if parsed.TokenType != tokenTypeRefresh {
		return nil, domain.ErrRefreshTokenInvalid("token is not a refresh token")
	}
	return extractClaims(parsed, true)
}

func (m *JWTManager) parse(tokenStr string) (*jwtClaims, error) {
	claims := &jwtClaims{}
	tok, err := jwt.ParseWithClaims(
		tokenStr,
		claims,
		func(t *jwt.Token) (any, error) {
			if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
				return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
			}
			return m.secret, nil
		},
		jwt.WithTimeFunc(m.now),
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
	)
	if err != nil {
		return nil, err
	}
	if !tok.Valid {
		return nil, errors.New("token is not valid")
	}
	return claims, nil
}

func extractClaims(parsed *jwtClaims, isRefresh bool) (*Claims, error) {
	uid, err := uuid.Parse(parsed.Subject)
	if err != nil {
		if isRefresh {
			return nil, domain.ErrRefreshTokenInvalid("invalid refresh token subject")
		}
		return nil, domain.ErrTokenInvalid("invalid token subject")
	}
	role := domain.UserRole(parsed.Role)
	switch role {
	case domain.RoleUser, domain.RoleSeller, domain.RoleAdmin:
	default:
		if isRefresh {
			return nil, domain.ErrRefreshTokenInvalid("invalid refresh token role")
		}
		return nil, domain.ErrTokenInvalid("invalid token role")
	}
	return &Claims{
		UserID: uid,
		Role:   role,
	}, nil
}

// HashRefreshToken returns the lowercase hex SHA-256 hash of a raw refresh token.
func HashRefreshToken(rawToken string) string {
	sum := sha256.Sum256([]byte(rawToken))
	return hex.EncodeToString(sum[:])
}
