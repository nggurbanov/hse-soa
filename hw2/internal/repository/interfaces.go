package repository

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"marketplace/internal/domain"
)

// ErrNotFound is returned by repositories when a requested row does not exist.
var ErrNotFound = errors.New("record not found")

// ErrConflict is returned by repositories on unique constraint violations.
var ErrConflict = errors.New("unique constraint violation")

// Transactor runs a callback inside a single database transaction.
type Transactor interface {
	WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error
}

// HealthChecker verifies database connectivity.
type HealthChecker interface {
	Ping(ctx context.Context) error
}

type UserRepository interface {
	Create(ctx context.Context, user *domain.User) error
	GetByEmail(ctx context.Context, email string) (*domain.User, error)
	GetByID(ctx context.Context, id uuid.UUID) (*domain.User, error)
	LockByID(ctx context.Context, id uuid.UUID) error
}

type RefreshTokenRepository interface {
	Create(ctx context.Context, token *domain.RefreshToken) error
	GetByHashForUpdate(ctx context.Context, tokenHash string) (*domain.RefreshToken, error)
	Revoke(ctx context.Context, id uuid.UUID, revokedAt time.Time) error
}

type ProductRepository interface {
	Create(ctx context.Context, p *domain.Product) error
	GetByID(ctx context.Context, id uuid.UUID) (*domain.Product, error)
	List(ctx context.Context, filter domain.ProductFilter) ([]domain.Product, int64, error)
	Update(ctx context.Context, p *domain.Product) error
	SoftDelete(ctx context.Context, id uuid.UUID) (*domain.Product, error)
	// GetByIDsForUpdate locks the requested products in ascending UUID order (SELECT ... FOR UPDATE).
	GetByIDsForUpdate(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]*domain.Product, error)
	UpdateStock(ctx context.Context, id uuid.UUID, newStock int) error
}

type PromoCodeRepository interface {
	Create(ctx context.Context, promo *domain.PromoCode) error
	GetByCodeForUpdate(ctx context.Context, code string) (*domain.PromoCode, error)
	GetByIDForUpdate(ctx context.Context, id uuid.UUID) (*domain.PromoCode, error)
	UpdateCurrentUses(ctx context.Context, id uuid.UUID, currentUses int) error
}

type OrderRepository interface {
	HasActiveOrder(ctx context.Context, userID uuid.UUID) (uuid.UUID, bool, error)
	Create(ctx context.Context, order *domain.Order) error
	GetByID(ctx context.Context, id uuid.UUID) (*domain.Order, error)
	GetByIDForUpdate(ctx context.Context, id uuid.UUID) (*domain.Order, error)
	Update(ctx context.Context, order *domain.Order) error
	ReplaceItems(ctx context.Context, orderID uuid.UUID, items []domain.OrderItem) error
	UpdateStatus(ctx context.Context, id uuid.UUID, status domain.OrderStatus) (time.Time, error)
}

type UserOperationRepository interface {
	GetLastOperation(ctx context.Context, userID uuid.UUID, opType domain.OperationType) (*domain.UserOperation, error)
	Record(ctx context.Context, op *domain.UserOperation) error
}
