package handler

import (
	"context"
	"net/http"

	"github.com/google/uuid"

	"marketplace/internal/domain"
	"marketplace/internal/generated"
	"marketplace/internal/middleware"
)

// CreateOrder implements POST /orders.
func (s *Server) CreateOrder(ctx context.Context, request generated.CreateOrderRequestObject) (generated.CreateOrderResponseObject, error) {
	claims, appErr := middleware.ValidateContextClaims(ctx)
	if appErr != nil {
		return generated.CreateOrder401JSONResponse{
			UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
		}, nil
	}
	if request.Body == nil {
		errResp := domain.ErrValidation("request body is required", nil).ToErrorResponse()
		return generated.CreateOrder400JSONResponse{
			ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(errResp),
		}, nil
	}

	items := toDomainOrderItems(request.Body.Items)
	order, err := s.orderSvc.CreateOrder(ctx, *claims, items, request.Body.PromoCode)
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.CreateOrder400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.CreateOrder401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusForbidden:
				return generated.CreateOrder403JSONResponse{
					ForbiddenErrorJSONResponse: generated.ForbiddenErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusNotFound:
				return generated.CreateOrder404JSONResponse{
					NotFoundErrorJSONResponse: generated.NotFoundErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusConflict:
				return generated.CreateOrder409JSONResponse{
					ConflictErrorJSONResponse: generated.ConflictErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnprocessableEntity:
				return generated.CreateOrder422JSONResponse{
					UnprocessableErrorJSONResponse: generated.UnprocessableErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusTooManyRequests:
				return generated.CreateOrder429JSONResponse{
					TooManyRequestsErrorJSONResponse: generated.TooManyRequestsErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.CreateOrder201JSONResponse(toOrderResponse(order)), nil
}

// GetOrderById implements GET /orders/{id}.
func (s *Server) GetOrderById(ctx context.Context, request generated.GetOrderByIdRequestObject) (generated.GetOrderByIdResponseObject, error) {
	claims, appErr := middleware.ValidateContextClaims(ctx)
	if appErr != nil {
		return generated.GetOrderById401JSONResponse{
			UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
		}, nil
	}

	order, err := s.orderSvc.GetOrderByID(ctx, *claims, uuid.UUID(request.Id))
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.GetOrderById400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.GetOrderById401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusForbidden:
				return generated.GetOrderById403JSONResponse{
					ForbiddenErrorJSONResponse: generated.ForbiddenErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusNotFound:
				return generated.GetOrderById404JSONResponse{
					NotFoundErrorJSONResponse: generated.NotFoundErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.GetOrderById200JSONResponse(toOrderResponse(order)), nil
}

// UpdateOrder implements PUT /orders/{id}.
func (s *Server) UpdateOrder(ctx context.Context, request generated.UpdateOrderRequestObject) (generated.UpdateOrderResponseObject, error) {
	claims, appErr := middleware.ValidateContextClaims(ctx)
	if appErr != nil {
		return generated.UpdateOrder401JSONResponse{
			UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
		}, nil
	}
	if request.Body == nil {
		errResp := domain.ErrValidation("request body is required", nil).ToErrorResponse()
		return generated.UpdateOrder400JSONResponse{
			ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(errResp),
		}, nil
	}

	items := toDomainOrderItems(request.Body.Items)
	order, err := s.orderSvc.UpdateOrder(ctx, *claims, uuid.UUID(request.Id), items)
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.UpdateOrder400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.UpdateOrder401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusForbidden:
				return generated.UpdateOrder403JSONResponse{
					ForbiddenErrorJSONResponse: generated.ForbiddenErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusNotFound:
				return generated.UpdateOrder404JSONResponse{
					NotFoundErrorJSONResponse: generated.NotFoundErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusConflict:
				return generated.UpdateOrder409JSONResponse{
					ConflictErrorJSONResponse: generated.ConflictErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusTooManyRequests:
				return generated.UpdateOrder429JSONResponse{
					TooManyRequestsErrorJSONResponse: generated.TooManyRequestsErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.UpdateOrder200JSONResponse(toOrderResponse(order)), nil
}

// CancelOrder implements POST /orders/{id}/cancel.
func (s *Server) CancelOrder(ctx context.Context, request generated.CancelOrderRequestObject) (generated.CancelOrderResponseObject, error) {
	claims, appErr := middleware.ValidateContextClaims(ctx)
	if appErr != nil {
		return generated.CancelOrder401JSONResponse{
			UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
		}, nil
	}

	order, err := s.orderSvc.CancelOrder(ctx, *claims, uuid.UUID(request.Id))
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.CancelOrder400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.CancelOrder401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusForbidden:
				return generated.CancelOrder403JSONResponse{
					ForbiddenErrorJSONResponse: generated.ForbiddenErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusNotFound:
				return generated.CancelOrder404JSONResponse{
					NotFoundErrorJSONResponse: generated.NotFoundErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusConflict:
				return generated.CancelOrder409JSONResponse{
					ConflictErrorJSONResponse: generated.ConflictErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.CancelOrder200JSONResponse(toOrderResponse(order)), nil
}

// TransitionOrderStatus implements POST /orders/{id}/status (ADMIN only).
func (s *Server) TransitionOrderStatus(ctx context.Context, request generated.TransitionOrderStatusRequestObject) (generated.TransitionOrderStatusResponseObject, error) {
	if _, appErr := middleware.ValidateContextClaims(ctx); appErr != nil {
		return generated.TransitionOrderStatus401JSONResponse{
			UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
		}, nil
	}
	if request.Body == nil {
		errResp := domain.ErrValidation("request body is required", nil).ToErrorResponse()
		return generated.TransitionOrderStatus400JSONResponse{
			ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(errResp),
		}, nil
	}

	order, err := s.orderSvc.TransitionOrderStatus(ctx, uuid.UUID(request.Id), domain.OrderStatus(request.Body.Status))
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.TransitionOrderStatus400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.TransitionOrderStatus401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusForbidden:
				return generated.TransitionOrderStatus403JSONResponse{
					ForbiddenErrorJSONResponse: generated.ForbiddenErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusNotFound:
				return generated.TransitionOrderStatus404JSONResponse{
					NotFoundErrorJSONResponse: generated.NotFoundErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusConflict:
				return generated.TransitionOrderStatus409JSONResponse{
					ConflictErrorJSONResponse: generated.ConflictErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.TransitionOrderStatus200JSONResponse(toOrderResponse(order)), nil
}

func toDomainOrderItems(in []generated.OrderItemInput) []domain.OrderItemInput {
	out := make([]domain.OrderItemInput, len(in))
	for i, it := range in {
		out[i] = domain.OrderItemInput{
			ProductID: uuid.UUID(it.ProductId),
			Quantity:  it.Quantity,
		}
	}
	return out
}
