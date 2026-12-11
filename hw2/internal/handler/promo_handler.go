package handler

import (
	"context"
	"net/http"

	"github.com/shopspring/decimal"

	"marketplace/internal/domain"
	"marketplace/internal/generated"
	"marketplace/internal/middleware"
	"marketplace/internal/service"
)

// CreatePromoCode implements POST /promo-codes.
func (s *Server) CreatePromoCode(ctx context.Context, request generated.CreatePromoCodeRequestObject) (generated.CreatePromoCodeResponseObject, error) {
	if _, appErr := middleware.ValidateContextClaims(ctx); appErr != nil {
		return generated.CreatePromoCode401JSONResponse{
			UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
		}, nil
	}
	if request.Body == nil {
		errResp := domain.ErrValidation("request body is required", nil).ToErrorResponse()
		return generated.CreatePromoCode400JSONResponse{
			ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(errResp),
		}, nil
	}

	active := true
	if request.Body.Active != nil {
		active = *request.Body.Active
	}

	promo, err := s.promoSvc.Create(ctx, service.PromoCodeInput{
		Code:           request.Body.Code,
		DiscountType:   domain.DiscountType(request.Body.DiscountType),
		DiscountValue:  decimal.NewFromFloat(request.Body.DiscountValue),
		MinOrderAmount: decimal.NewFromFloat(request.Body.MinOrderAmount),
		MaxUses:        request.Body.MaxUses,
		ValidFrom:      request.Body.ValidFrom,
		ValidUntil:     request.Body.ValidUntil,
		Active:         active,
	})
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.CreatePromoCode400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.CreatePromoCode401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusForbidden:
				return generated.CreatePromoCode403JSONResponse{
					ForbiddenErrorJSONResponse: generated.ForbiddenErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusConflict:
				return generated.CreatePromoCode409JSONResponse{
					ConflictErrorJSONResponse: generated.ConflictErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.CreatePromoCode201JSONResponse(toPromoCodeResponse(promo)), nil
}
