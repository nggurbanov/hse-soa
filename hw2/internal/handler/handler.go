package handler

import (
	"context"
	"time"

	openapi_types "github.com/oapi-codegen/runtime/types"

	"marketplace/internal/domain"
	"marketplace/internal/generated"
	"marketplace/internal/repository"
	"marketplace/internal/service"
)

// Compile-time check that Server implements the generated StrictServerInterface.
var _ generated.StrictServerInterface = (*Server)(nil)

// Server implements all OpenAPI HTTP endpoints strictly using generated DTOs and response types.
type Server struct {
	health     repository.HealthChecker
	authSvc    *service.AuthService
	productSvc *service.ProductService
	orderSvc   *service.OrderService
	promoSvc   *service.PromoCodeService
	now        func() time.Time
}

func NewServer(
	health repository.HealthChecker,
	authSvc *service.AuthService,
	productSvc *service.ProductService,
	orderSvc *service.OrderService,
	promoSvc *service.PromoCodeService,
) *Server {
	return &Server{
		health:     health,
		authSvc:    authSvc,
		productSvc: productSvc,
		orderSvc:   orderSvc,
		promoSvc:   promoSvc,
		now:        time.Now,
	}
}

// GetHealth implements GET /health.
func (s *Server) GetHealth(ctx context.Context, _ generated.GetHealthRequestObject) (generated.GetHealthResponseObject, error) {
	now := s.now().UTC()
	if s.health != nil {
		if err := s.health.Ping(ctx); err != nil {
			details := map[string]any{"database": "unreachable"}
			return generated.GetHealth503JSONResponse{
				ErrorCode: generated.INTERNALERROR,
				Message:   "database unavailable",
				Details:   &details,
			}, nil
		}
	}
	return generated.GetHealth200JSONResponse{
		Status:    "ok",
		Database:  "ok",
		Timestamp: now,
	}, nil
}

func toAuthResponse(res *service.AuthResult) generated.AuthResponse {
	return generated.AuthResponse{
		AccessToken:  res.AccessToken,
		RefreshToken: res.RefreshToken,
		TokenType:    "Bearer",
		ExpiresIn:    res.ExpiresIn,
		User: generated.UserResponse{
			Id:        openapi_types.UUID(res.User.ID),
			Email:     openapi_types.Email(res.User.Email),
			Role:      generated.UserRole(res.User.Role),
			CreatedAt: res.User.CreatedAt.UTC(),
		},
	}
}

func toProductResponse(p *domain.Product) generated.ProductResponse {
	return generated.ProductResponse{
		Id:          openapi_types.UUID(p.ID),
		Name:        p.Name,
		Description: p.Description,
		Price:       p.Price.Round(2).InexactFloat64(),
		Stock:       p.Stock,
		Category:    p.Category,
		Status:      generated.ProductStatus(p.Status),
		SellerId:    openapi_types.UUID(p.SellerID),
		CreatedAt:   p.CreatedAt.UTC(),
		UpdatedAt:   p.UpdatedAt.UTC(),
	}
}

func toOrderResponse(o *domain.Order) generated.OrderResponse {
	items := make([]generated.OrderItemResponse, len(o.Items))
	for i, it := range o.Items {
		items[i] = generated.OrderItemResponse{
			Id:           openapi_types.UUID(it.ID),
			ProductId:    openapi_types.UUID(it.ProductID),
			Quantity:     it.Quantity,
			PriceAtOrder: it.PriceAtOrder.Round(2).InexactFloat64(),
		}
	}

	var promoID *openapi_types.UUID
	if o.PromoCodeID != nil {
		pid := openapi_types.UUID(*o.PromoCodeID)
		promoID = &pid
	}

	return generated.OrderResponse{
		Id:             openapi_types.UUID(o.ID),
		UserId:         openapi_types.UUID(o.UserID),
		Status:         generated.OrderStatus(o.Status),
		PromoCodeId:    promoID,
		PromoCode:      o.PromoCode,
		TotalAmount:    o.TotalAmount.Round(2).InexactFloat64(),
		DiscountAmount: o.DiscountAmount.Round(2).InexactFloat64(),
		Items:          items,
		CreatedAt:      o.CreatedAt.UTC(),
		UpdatedAt:      o.UpdatedAt.UTC(),
	}
}

func toPromoCodeResponse(p *domain.PromoCode) generated.PromoCodeResponse {
	return generated.PromoCodeResponse{
		Id:             openapi_types.UUID(p.ID),
		Code:           p.Code,
		DiscountType:   generated.DiscountType(p.DiscountType),
		DiscountValue:  p.DiscountValue.Round(2).InexactFloat64(),
		MinOrderAmount: p.MinOrderAmount.Round(2).InexactFloat64(),
		MaxUses:        p.MaxUses,
		CurrentUses:    p.CurrentUses,
		ValidFrom:      p.ValidFrom.UTC(),
		ValidUntil:     p.ValidUntil.UTC(),
		Active:         p.Active,
		CreatedAt:      p.CreatedAt.UTC(),
		UpdatedAt:      p.UpdatedAt.UTC(),
	}
}
