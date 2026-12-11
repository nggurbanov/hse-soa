package repository

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"marketplace/internal/domain"
)

type PGProductRepository struct {
	pool *pgxpool.Pool
}

func NewPGProductRepository(pool *pgxpool.Pool) *PGProductRepository {
	return &PGProductRepository{pool: pool}
}

func (r *PGProductRepository) Create(ctx context.Context, p *domain.Product) error {
	q := querier(ctx, r.pool)
	err := q.QueryRow(ctx, `
		INSERT INTO products (id, name, description, price, stock, category, status, seller_id)
		VALUES ($1, $2, $3, $4::numeric, $5, $6, $7, $8)
		RETURNING created_at, updated_at
	`, p.ID, p.Name, p.Description, p.Price.StringFixed(2), p.Stock, p.Category, string(p.Status), p.SellerID).
		Scan(&p.CreatedAt, &p.UpdatedAt)
	if err != nil {
		return fmt.Errorf("create product: %w", err)
	}
	return nil
}

func (r *PGProductRepository) GetByID(ctx context.Context, id uuid.UUID) (*domain.Product, error) {
	q := querier(ctx, r.pool)
	p, err := scanProduct(q.QueryRow(ctx, `
		SELECT id, name, description, price::text, stock, category, status, seller_id, created_at, updated_at
		FROM products
		WHERE id = $1
	`, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get product by id: %w", err)
	}
	return p, nil
}

func (r *PGProductRepository) List(ctx context.Context, filter domain.ProductFilter) ([]domain.Product, int64, error) {
	q := querier(ctx, r.pool)

	var where []string
	var args []any
	argPos := 1

	if filter.Status != nil {
		where = append(where, fmt.Sprintf("status = $%d", argPos))
		args = append(args, string(*filter.Status))
		argPos++
	}
	if filter.Category != nil {
		where = append(where, fmt.Sprintf("category = $%d", argPos))
		args = append(args, *filter.Category)
		argPos++
	}

	whereClause := ""
	if len(where) > 0 {
		whereClause = "WHERE " + strings.Join(where, " AND ")
	}

	var total int64
	countSQL := fmt.Sprintf("SELECT COUNT(*) FROM products %s", whereClause)
	if err := q.QueryRow(ctx, countSQL, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count products: %w", err)
	}

	offset := filter.Page * filter.Size
	listSQL := fmt.Sprintf(`
		SELECT id, name, description, price::text, stock, category, status, seller_id, created_at, updated_at
		FROM products
		%s
		ORDER BY created_at DESC, id ASC
		LIMIT $%d OFFSET $%d
	`, whereClause, argPos, argPos+1)

	listArgs := append(append([]any{}, args...), filter.Size, offset)
	rows, err := q.Query(ctx, listSQL, listArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("list products: %w", err)
	}
	defer rows.Close()

	products := make([]domain.Product, 0)
	for rows.Next() {
		p, err := scanProduct(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan product row: %w", err)
		}
		products = append(products, *p)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate products: %w", err)
	}
	return products, total, nil
}

func (r *PGProductRepository) Update(ctx context.Context, p *domain.Product) error {
	q := querier(ctx, r.pool)
	err := q.QueryRow(ctx, `
		UPDATE products
		SET name = $2, description = $3, price = $4::numeric, stock = $5, category = $6, status = $7
		WHERE id = $1
		RETURNING updated_at
	`, p.ID, p.Name, p.Description, p.Price.StringFixed(2), p.Stock, p.Category, string(p.Status)).
		Scan(&p.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("update product: %w", err)
	}
	return nil
}

func (r *PGProductRepository) SoftDelete(ctx context.Context, id uuid.UUID) (*domain.Product, error) {
	q := querier(ctx, r.pool)
	p, err := scanProduct(q.QueryRow(ctx, `
		UPDATE products
		SET status = $2
		WHERE id = $1
		RETURNING id, name, description, price::text, stock, category, status, seller_id, created_at, updated_at
	`, id, string(domain.ProductStatusArchived)))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("soft delete product: %w", err)
	}
	return p, nil
}

// GetByIDsForUpdate locks the specified products in ascending UUID order to prevent deadlocks.
func (r *PGProductRepository) GetByIDsForUpdate(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]*domain.Product, error) {
	result := make(map[uuid.UUID]*domain.Product, len(ids))
	if len(ids) == 0 {
		return result, nil
	}

	idStrings := make([]string, len(ids))
	for i, id := range ids {
		idStrings[i] = id.String()
	}

	q := querier(ctx, r.pool)
	rows, err := q.Query(ctx, `
		SELECT id, name, description, price::text, stock, category, status, seller_id, created_at, updated_at
		FROM products
		WHERE id = ANY($1::uuid[])
		ORDER BY id ASC
		FOR UPDATE
	`, idStrings)
	if err != nil {
		return nil, fmt.Errorf("lock products for update: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		p, err := scanProduct(rows)
		if err != nil {
			return nil, fmt.Errorf("scan locked product: %w", err)
		}
		result[p.ID] = p
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate locked products: %w", err)
	}
	return result, nil
}

func (r *PGProductRepository) UpdateStock(ctx context.Context, id uuid.UUID, newStock int) error {
	q := querier(ctx, r.pool)
	tag, err := q.Exec(ctx, `
		UPDATE products
		SET stock = $2
		WHERE id = $1
	`, id, newStock)
	if err != nil {
		return fmt.Errorf("update product stock: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanProduct(s rowScanner) (*domain.Product, error) {
	var p domain.Product
	var priceStr string
	var status string
	if err := s.Scan(
		&p.ID,
		&p.Name,
		&p.Description,
		&priceStr,
		&p.Stock,
		&p.Category,
		&status,
		&p.SellerID,
		&p.CreatedAt,
		&p.UpdatedAt,
	); err != nil {
		return nil, err
	}
	price, err := parseDecimal(priceStr)
	if err != nil {
		return nil, err
	}
	p.Price = price
	p.Status = domain.ProductStatus(status)
	return &p, nil
}
