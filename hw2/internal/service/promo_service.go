package service

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"marketplace/internal/domain"
	"marketplace/internal/repository"
)

type PromoCodeInput struct {
	Code           string
	DiscountType   domain.DiscountType
	DiscountValue  decimal.Decimal
	MinOrderAmount decimal.Decimal
	MaxUses        int
	ValidFrom      time.Time
	ValidUntil     time.Time
	Active         bool
}

type PromoCodeService struct {
	promos repository.PromoCodeRepository
}

func NewPromoCodeService(promos repository.PromoCodeRepository) *PromoCodeService {
	return &PromoCodeService{promos: promos}
}

func (s *PromoCodeService) Create(ctx context.Context, input PromoCodeInput) (*domain.PromoCode, error) {
	if !input.ValidUntil.After(input.ValidFrom) {
		return nil, domain.ErrValidation("request validation failed", map[string]any{
			"errors": []map[string]any{
				{
					"field":  "valid_until",
					"reason": "must be strictly after valid_from",
				},
			},
		})
	}

	promo := &domain.PromoCode{
		ID:             uuid.New(),
		Code:           input.Code,
		DiscountType:   input.DiscountType,
		DiscountValue:  input.DiscountValue.Round(2),
		MinOrderAmount: input.MinOrderAmount.Round(2),
		MaxUses:        input.MaxUses,
		CurrentUses:    0,
		ValidFrom:      input.ValidFrom.UTC(),
		ValidUntil:     input.ValidUntil.UTC(),
		Active:         input.Active,
	}

	if err := s.promos.Create(ctx, promo); err != nil {
		if errors.Is(err, repository.ErrConflict) {
			return nil, domain.ErrPromoCodeAlreadyExists(input.Code)
		}
		return nil, domain.ErrInternal(err)
	}
	return promo, nil
}
