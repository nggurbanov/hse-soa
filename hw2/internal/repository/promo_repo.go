package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"marketplace/internal/domain"
)

type PGPromoCodeRepository struct {
	pool *pgxpool.Pool
}

func NewPGPromoCodeRepository(pool *pgxpool.Pool) *PGPromoCodeRepository {
	return &PGPromoCodeRepository{pool: pool}
}

func (r *PGPromoCodeRepository) Create(ctx context.Context, promo *domain.PromoCode) error {
	q := querier(ctx, r.pool)
	err := q.QueryRow(ctx, `
		INSERT INTO promo_codes (
			id, code, discount_type, discount_value, min_order_amount,
			max_uses, current_uses, valid_from, valid_until, active
		)
		VALUES ($1, $2, $3, $4::numeric, $5::numeric, $6, $7, $8, $9, $10)
		RETURNING created_at, updated_at
	`,
		promo.ID,
		promo.Code,
		string(promo.DiscountType),
		promo.DiscountValue.StringFixed(2),
		promo.MinOrderAmount.StringFixed(2),
		promo.MaxUses,
		promo.CurrentUses,
		promo.ValidFrom,
		promo.ValidUntil,
		promo.Active,
	).Scan(&promo.CreatedAt, &promo.UpdatedAt)
	if err != nil {
		if isUniqueViolation(err) {
			return ErrConflict
		}
		return fmt.Errorf("create promo code: %w", err)
	}
	return nil
}

func (r *PGPromoCodeRepository) GetByCodeForUpdate(ctx context.Context, code string) (*domain.PromoCode, error) {
	q := querier(ctx, r.pool)
	p, err := scanPromoCode(q.QueryRow(ctx, `
		SELECT id, code, discount_type, discount_value::text, min_order_amount::text,
		       max_uses, current_uses, valid_from, valid_until, active, created_at, updated_at
		FROM promo_codes
		WHERE code = $1
		FOR UPDATE
	`, code))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get promo code by code for update: %w", err)
	}
	return p, nil
}

func (r *PGPromoCodeRepository) GetByIDForUpdate(ctx context.Context, id uuid.UUID) (*domain.PromoCode, error) {
	q := querier(ctx, r.pool)
	p, err := scanPromoCode(q.QueryRow(ctx, `
		SELECT id, code, discount_type, discount_value::text, min_order_amount::text,
		       max_uses, current_uses, valid_from, valid_until, active, created_at, updated_at
		FROM promo_codes
		WHERE id = $1
		FOR UPDATE
	`, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get promo code by id for update: %w", err)
	}
	return p, nil
}

func (r *PGPromoCodeRepository) UpdateCurrentUses(ctx context.Context, id uuid.UUID, currentUses int) error {
	q := querier(ctx, r.pool)
	tag, err := q.Exec(ctx, `
		UPDATE promo_codes
		SET current_uses = $2
		WHERE id = $1
	`, id, currentUses)
	if err != nil {
		return fmt.Errorf("update promo code current_uses: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func scanPromoCode(s rowScanner) (*domain.PromoCode, error) {
	var p domain.PromoCode
	var discountType string
	var discountValStr, minAmountStr string
	if err := s.Scan(
		&p.ID,
		&p.Code,
		&discountType,
		&discountValStr,
		&minAmountStr,
		&p.MaxUses,
		&p.CurrentUses,
		&p.ValidFrom,
		&p.ValidUntil,
		&p.Active,
		&p.CreatedAt,
		&p.UpdatedAt,
	); err != nil {
		return nil, err
	}
	dv, err := parseDecimal(discountValStr)
	if err != nil {
		return nil, err
	}
	ma, err := parseDecimal(minAmountStr)
	if err != nil {
		return nil, err
	}
	p.DiscountType = domain.DiscountType(discountType)
	p.DiscountValue = dv
	p.MinOrderAmount = ma
	return &p, nil
}
