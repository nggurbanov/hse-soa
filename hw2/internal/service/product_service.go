package service

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"marketplace/internal/auth"
	"marketplace/internal/domain"
	"marketplace/internal/repository"
)

type ProductInput struct {
	Name        string
	Description *string
	Price       decimal.Decimal
	Stock       int
	Category    string
	Status      domain.ProductStatus
}

type ProductService struct {
	products repository.ProductRepository
}

func NewProductService(products repository.ProductRepository) *ProductService {
	return &ProductService{products: products}
}

func (s *ProductService) Create(ctx context.Context, caller auth.Claims, input ProductInput) (*domain.Product, error) {
	p := &domain.Product{
		ID:          uuid.New(),
		Name:        input.Name,
		Description: input.Description,
		Price:       input.Price.Round(2),
		Stock:       input.Stock,
		Category:    input.Category,
		Status:      input.Status,
		SellerID:    caller.UserID,
	}
	if err := s.products.Create(ctx, p); err != nil {
		return nil, domain.ErrInternal(err)
	}
	return p, nil
}

func (s *ProductService) GetByID(ctx context.Context, id uuid.UUID) (*domain.Product, error) {
	p, err := s.products.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, domain.ErrProductNotFound(id)
		}
		return nil, domain.ErrInternal(err)
	}
	return p, nil
}

func (s *ProductService) List(ctx context.Context, filter domain.ProductFilter) ([]domain.Product, int64, error) {
	items, total, err := s.products.List(ctx, filter)
	if err != nil {
		return nil, 0, domain.ErrInternal(err)
	}
	return items, total, nil
}

func (s *ProductService) Update(ctx context.Context, caller auth.Claims, id uuid.UUID, input ProductInput) (*domain.Product, error) {
	existing, err := s.products.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, domain.ErrProductNotFound(id)
		}
		return nil, domain.ErrInternal(err)
	}

	if caller.Role != domain.RoleAdmin && existing.SellerID != caller.UserID {
		return nil, domain.ErrAccessDenied("sellers can only modify their own products")
	}

	existing.Name = input.Name
	existing.Description = input.Description
	existing.Price = input.Price.Round(2)
	existing.Stock = input.Stock
	existing.Category = input.Category
	existing.Status = input.Status

	if err := s.products.Update(ctx, existing); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, domain.ErrProductNotFound(id)
		}
		return nil, domain.ErrInternal(err)
	}
	return existing, nil
}

// SoftDelete marks a product as ARCHIVED without physically deleting it.
func (s *ProductService) SoftDelete(ctx context.Context, caller auth.Claims, id uuid.UUID) (*domain.Product, error) {
	existing, err := s.products.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, domain.ErrProductNotFound(id)
		}
		return nil, domain.ErrInternal(err)
	}

	if caller.Role != domain.RoleAdmin && existing.SellerID != caller.UserID {
		return nil, domain.ErrAccessDenied("sellers can only delete their own products")
	}

	archived, err := s.products.SoftDelete(ctx, id)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, domain.ErrProductNotFound(id)
		}
		return nil, domain.ErrInternal(err)
	}
	return archived, nil
}
