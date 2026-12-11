package service

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"

	"marketplace/internal/auth"
	"marketplace/internal/domain"
	"marketplace/internal/repository"
)

type AuthResult struct {
	User         domain.User
	AccessToken  string
	RefreshToken string
	ExpiresIn    int64
}

type AuthService struct {
	tx          repository.Transactor
	users       repository.UserRepository
	refreshRepo repository.RefreshTokenRepository
	jwt         *auth.JWTManager
	now         func() time.Time
}

func NewAuthService(
	tx repository.Transactor,
	users repository.UserRepository,
	refreshRepo repository.RefreshTokenRepository,
	jwt *auth.JWTManager,
) *AuthService {
	return &AuthService{
		tx:          tx,
		users:       users,
		refreshRepo: refreshRepo,
		jwt:         jwt,
		now:         time.Now,
	}
}

func (s *AuthService) WithClock(now func() time.Time) *AuthService {
	s.now = now
	return s
}

func (s *AuthService) Register(ctx context.Context, email, password string, role *domain.UserRole) (*AuthResult, error) {
	normalizedEmail := strings.TrimSpace(strings.ToLower(email))
	userRole := domain.RoleUser
	if role != nil && *role != "" {
		userRole = *role
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return nil, domain.ErrInternal(err)
	}

	user := &domain.User{
		ID:           uuid.New(),
		Email:        normalizedEmail,
		PasswordHash: string(hash),
		Role:         userRole,
	}

	var result *AuthResult
	err = s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if err := s.users.Create(txCtx, user); err != nil {
			if errors.Is(err, repository.ErrConflict) {
				return domain.ErrUserAlreadyExists(normalizedEmail)
			}
			return domain.ErrInternal(err)
		}

		res, err := s.issueTokens(txCtx, *user)
		if err != nil {
			return err
		}
		result = res
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *AuthService) Login(ctx context.Context, email, password string) (*AuthResult, error) {
	normalizedEmail := strings.TrimSpace(strings.ToLower(email))

	user, err := s.users.GetByEmail(ctx, normalizedEmail)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, domain.ErrInvalidCredentials()
		}
		return nil, domain.ErrInternal(err)
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)); err != nil {
		return nil, domain.ErrInvalidCredentials()
	}

	var result *AuthResult
	err = s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		res, err := s.issueTokens(txCtx, *user)
		if err != nil {
			return err
		}
		result = res
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// Refresh validates the incoming refresh token against the stateful refresh_tokens table,
// revokes the old token (token rotation), and issues a fresh access/refresh token pair.
func (s *AuthService) Refresh(ctx context.Context, rawRefreshToken string) (*AuthResult, error) {
	claims, err := s.jwt.ParseRefreshToken(rawRefreshToken)
	if err != nil {
		return nil, err
	}

	tokenHash := auth.HashRefreshToken(rawRefreshToken)
	now := s.now().UTC()

	var result *AuthResult
	err = s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		stored, err := s.refreshRepo.GetByHashForUpdate(txCtx, tokenHash)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return domain.ErrRefreshTokenInvalid("refresh token not recognized")
			}
			return domain.ErrInternal(err)
		}

		if stored.RevokedAt != nil {
			return domain.ErrRefreshTokenInvalid("refresh token has already been revoked")
		}
		if !now.Before(stored.ExpiresAt) {
			return domain.ErrRefreshTokenInvalid("refresh token has expired")
		}
		if stored.UserID != claims.UserID {
			return domain.ErrRefreshTokenInvalid("refresh token subject mismatch")
		}

		if err := s.refreshRepo.Revoke(txCtx, stored.ID, now); err != nil {
			return domain.ErrInternal(err)
		}

		user, err := s.users.GetByID(txCtx, stored.UserID)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return domain.ErrRefreshTokenInvalid("user no longer exists")
			}
			return domain.ErrInternal(err)
		}

		res, err := s.issueTokens(txCtx, *user)
		if err != nil {
			return err
		}
		result = res
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *AuthService) issueTokens(ctx context.Context, user domain.User) (*AuthResult, error) {
	accessToken, _, err := s.jwt.GenerateAccessToken(user.ID, user.Role)
	if err != nil {
		return nil, domain.ErrInternal(err)
	}

	refreshToken, refreshExp, err := s.jwt.GenerateRefreshToken(user.ID, user.Role)
	if err != nil {
		return nil, domain.ErrInternal(err)
	}

	rt := &domain.RefreshToken{
		ID:        uuid.New(),
		UserID:    user.ID,
		TokenHash: auth.HashRefreshToken(refreshToken),
		ExpiresAt: refreshExp,
	}
	if err := s.refreshRepo.Create(ctx, rt); err != nil {
		return nil, domain.ErrInternal(err)
	}

	return &AuthResult{
		User:         user,
		AccessToken:  accessToken,
		RefreshToken: refreshToken,
		ExpiresIn:    int64(s.jwt.AccessTTL().Seconds()),
	}, nil
}
