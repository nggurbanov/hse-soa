package handler

import (
	"context"
	"net/http"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"marketplace/internal/domain"
	"marketplace/internal/generated"
	"marketplace/internal/middleware"
	"marketplace/internal/service"
)

// CreateProduct implements POST /products.
func (s *Server) CreateProduct(ctx context.Context, request generated.CreateProductRequestObject) (generated.CreateProductResponseObject, error) {
	claims, appErr := middleware.ValidateContextClaims(ctx)
	if appErr != nil {
		return generated.CreateProduct401JSONResponse{
			UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
		}, nil
	}
	if request.Body == nil {
		errResp := domain.ErrValidation("request body is required", nil).ToErrorResponse()
		return generated.CreateProduct400JSONResponse{
			ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(errResp),
		}, nil
	}

	product, err := s.productSvc.Create(ctx, *claims, service.ProductInput{
		Name:        request.Body.Name,
		Description: request.Body.Description,
		Price:       decimal.NewFromFloat(request.Body.Price),
		Stock:       request.Body.Stock,
		Category:    request.Body.Category,
		Status:      domain.ProductStatus(request.Body.Status),
	})
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.CreateProduct400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.CreateProduct401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusForbidden:
				return generated.CreateProduct403JSONResponse{
					ForbiddenErrorJSONResponse: generated.ForbiddenErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.CreateProduct201JSONResponse(toProductResponse(product)), nil
}

// ListProducts implements GET /products.
func (s *Server) ListProducts(ctx context.Context, request generated.ListProductsRequestObject) (generated.ListProductsResponseObject, error) {
	page := 0
	if request.Params.Page != nil {
		page = *request.Params.Page
	}
	size := 20
	if request.Params.Size != nil {
		size = *request.Params.Size
	}

	var status *domain.ProductStatus
	if request.Params.Status != nil {
		st := domain.ProductStatus(*request.Params.Status)
		status = &st
	}

	items, total, err := s.productSvc.List(ctx, domain.ProductFilter{
		Page:     page,
		Size:     size,
		Status:   status,
		Category: request.Params.Category,
	})
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.ListProducts400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.ListProducts401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	respItems := make([]generated.ProductResponse, len(items))
	for i := range items {
		respItems[i] = toProductResponse(&items[i])
	}

	return generated.ListProducts200JSONResponse{
		Items:         respItems,
		TotalElements: total,
		Page:          page,
		Size:          size,
	}, nil
}

// GetProductById implements GET /products/{id}.
func (s *Server) GetProductById(ctx context.Context, request generated.GetProductByIdRequestObject) (generated.GetProductByIdResponseObject, error) {
	product, err := s.productSvc.GetByID(ctx, uuid.UUID(request.Id))
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.GetProductById400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.GetProductById401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusNotFound:
				return generated.GetProductById404JSONResponse{
					NotFoundErrorJSONResponse: generated.NotFoundErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.GetProductById200JSONResponse(toProductResponse(product)), nil
}

// UpdateProduct implements PUT /products/{id}.
func (s *Server) UpdateProduct(ctx context.Context, request generated.UpdateProductRequestObject) (generated.UpdateProductResponseObject, error) {
	claims, appErr := middleware.ValidateContextClaims(ctx)
	if appErr != nil {
		return generated.UpdateProduct401JSONResponse{
			UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
		}, nil
	}
	if request.Body == nil {
		errResp := domain.ErrValidation("request body is required", nil).ToErrorResponse()
		return generated.UpdateProduct400JSONResponse{
			ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(errResp),
		}, nil
	}

	product, err := s.productSvc.Update(ctx, *claims, uuid.UUID(request.Id), service.ProductInput{
		Name:        request.Body.Name,
		Description: request.Body.Description,
		Price:       decimal.NewFromFloat(request.Body.Price),
		Stock:       request.Body.Stock,
		Category:    request.Body.Category,
		Status:      domain.ProductStatus(request.Body.Status),
	})
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.UpdateProduct400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.UpdateProduct401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusForbidden:
				return generated.UpdateProduct403JSONResponse{
					ForbiddenErrorJSONResponse: generated.ForbiddenErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusNotFound:
				return generated.UpdateProduct404JSONResponse{
					NotFoundErrorJSONResponse: generated.NotFoundErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.UpdateProduct200JSONResponse(toProductResponse(product)), nil
}

// DeleteProduct implements DELETE /products/{id} (soft-delete to ARCHIVED).
func (s *Server) DeleteProduct(ctx context.Context, request generated.DeleteProductRequestObject) (generated.DeleteProductResponseObject, error) {
	claims, appErr := middleware.ValidateContextClaims(ctx)
	if appErr != nil {
		return generated.DeleteProduct401JSONResponse{
			UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
		}, nil
	}

	product, err := s.productSvc.SoftDelete(ctx, *claims, uuid.UUID(request.Id))
	if err != nil {
		if ae, ok := domain.AsAppError(err); ok {
			switch ae.HTTPStatus {
			case http.StatusBadRequest:
				return generated.DeleteProduct400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.DeleteProduct401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusForbidden:
				return generated.DeleteProduct403JSONResponse{
					ForbiddenErrorJSONResponse: generated.ForbiddenErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			case http.StatusNotFound:
				return generated.DeleteProduct404JSONResponse{
					NotFoundErrorJSONResponse: generated.NotFoundErrorJSONResponse(ae.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.DeleteProduct200JSONResponse(toProductResponse(product)), nil
}
