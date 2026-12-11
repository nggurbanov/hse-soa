package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"marketplace/internal/domain"
)

type PGOrderRepository struct {
	pool *pgxpool.Pool
}

func NewPGOrderRepository(pool *pgxpool.Pool) *PGOrderRepository {
	return &PGOrderRepository{pool: pool}
}

func (r *PGOrderRepository) HasActiveOrder(ctx context.Context, userID uuid.UUID) (uuid.UUID, bool, error) {
	q := querier(ctx, r.pool)
	var id uuid.UUID
	err := q.QueryRow(ctx, `
		SELECT id
		FROM orders
		WHERE user_id = $1 AND status IN ('CREATED', 'PAYMENT_PENDING')
		LIMIT 1
	`, userID).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, false, nil
		}
		return uuid.Nil, false, fmt.Errorf("check active order: %w", err)
	}
	return id, true, nil
}

func (r *PGOrderRepository) Create(ctx context.Context, order *domain.Order) error {
	q := querier(ctx, r.pool)
	err := q.QueryRow(ctx, `
		INSERT INTO orders (id, user_id, status, promo_code_id, total_amount, discount_amount)
		VALUES ($1, $2, $3, $4, $5::numeric, $6::numeric)
		RETURNING created_at, updated_at
	`,
		order.ID,
		order.UserID,
		string(order.Status),
		order.PromoCodeID,
		order.TotalAmount.StringFixed(2),
		order.DiscountAmount.StringFixed(2),
	).Scan(&order.CreatedAt, &order.UpdatedAt)
	if err != nil {
		return fmt.Errorf("create order: %w", err)
	}

	for _, item := range order.Items {
		if _, err := q.Exec(ctx, `
			INSERT INTO order_items (id, order_id, product_id, quantity, price_at_order)
			VALUES ($1, $2, $3, $4, $5::numeric)
		`, item.ID, order.ID, item.ProductID, item.Quantity, item.PriceAtOrder.StringFixed(2)); err != nil {
			return fmt.Errorf("insert order item: %w", err)
		}
	}
	return nil
}

func (r *PGOrderRepository) GetByID(ctx context.Context, id uuid.UUID) (*domain.Order, error) {
	return r.getByID(ctx, id, false)
}

func (r *PGOrderRepository) GetByIDForUpdate(ctx context.Context, id uuid.UUID) (*domain.Order, error) {
	return r.getByID(ctx, id, true)
}

func (r *PGOrderRepository) getByID(ctx context.Context, id uuid.UUID, forUpdate bool) (*domain.Order, error) {
	q := querier(ctx, r.pool)
	// Note: PostgreSQL forbids FOR UPDATE on the nullable side of an outer join,
	// so when locking we lock `orders` first via `FOR UPDATE OF o`.
	lockClause := ""
	if forUpdate {
		lockClause = "FOR UPDATE OF o"
	}

	var o domain.Order
	var status string
	var totalStr, discountStr string
	err := q.QueryRow(ctx, fmt.Sprintf(`
		SELECT o.id, o.user_id, o.status, o.promo_code_id, pc.code,
		       o.total_amount::text, o.discount_amount::text, o.created_at, o.updated_at
		FROM orders o
		LEFT JOIN promo_codes pc ON pc.id = o.promo_code_id
		WHERE o.id = $1
		%s
	`, lockClause), id).Scan(
		&o.ID,
		&o.UserID,
		&status,
		&o.PromoCodeID,
		&o.PromoCode,
		&totalStr,
		&discountStr,
		&o.CreatedAt,
		&o.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get order by id: %w", err)
	}

	total, err := parseDecimal(totalStr)
	if err != nil {
		return nil, err
	}
	discount, err := parseDecimal(discountStr)
	if err != nil {
		return nil, err
	}
	o.Status = domain.OrderStatus(status)
	o.TotalAmount = total
	o.DiscountAmount = discount

	items, err := r.loadItems(ctx, q, o.ID)
	if err != nil {
		return nil, err
	}
	o.Items = items
	return &o, nil
}

func (r *PGOrderRepository) loadItems(ctx context.Context, q DBTX, orderID uuid.UUID) ([]domain.OrderItem, error) {
	rows, err := q.Query(ctx, `
		SELECT id, order_id, product_id, quantity, price_at_order::text
		FROM order_items
		WHERE order_id = $1
		ORDER BY product_id ASC
	`, orderID)
	if err != nil {
		return nil, fmt.Errorf("load order items: %w", err)
	}
	defer rows.Close()

	items := make([]domain.OrderItem, 0)
	for rows.Next() {
		var it domain.OrderItem
		var priceStr string
		if err := rows.Scan(&it.ID, &it.OrderID, &it.ProductID, &it.Quantity, &priceStr); err != nil {
			return nil, fmt.Errorf("scan order item: %w", err)
		}
		price, err := parseDecimal(priceStr)
		if err != nil {
			return nil, err
		}
		it.PriceAtOrder = price
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate order items: %w", err)
	}
	return items, nil
}

func (r *PGOrderRepository) Update(ctx context.Context, order *domain.Order) error {
	q := querier(ctx, r.pool)
	err := q.QueryRow(ctx, `
		UPDATE orders
		SET promo_code_id = $2, total_amount = $3::numeric, discount_amount = $4::numeric
		WHERE id = $1
		RETURNING updated_at
	`, order.ID, order.PromoCodeID, order.TotalAmount.StringFixed(2), order.DiscountAmount.StringFixed(2)).
		Scan(&order.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("update order: %w", err)
	}
	return nil
}

func (r *PGOrderRepository) ReplaceItems(ctx context.Context, orderID uuid.UUID, items []domain.OrderItem) error {
	q := querier(ctx, r.pool)
	if _, err := q.Exec(ctx, `DELETE FROM order_items WHERE order_id = $1`, orderID); err != nil {
		return fmt.Errorf("delete old order items: %w", err)
	}
	for _, item := range items {
		if _, err := q.Exec(ctx, `
			INSERT INTO order_items (id, order_id, product_id, quantity, price_at_order)
			VALUES ($1, $2, $3, $4, $5::numeric)
		`, item.ID, orderID, item.ProductID, item.Quantity, item.PriceAtOrder.StringFixed(2)); err != nil {
			return fmt.Errorf("insert replacement order item: %w", err)
		}
	}
	return nil
}

func (r *PGOrderRepository) UpdateStatus(ctx context.Context, id uuid.UUID, status domain.OrderStatus) (time.Time, error) {
	q := querier(ctx, r.pool)
	var updatedAt time.Time
	err := q.QueryRow(ctx, `
		UPDATE orders
		SET status = $2
		WHERE id = $1
		RETURNING updated_at
	`, id, string(status)).Scan(&updatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return time.Time{}, ErrNotFound
		}
		return time.Time{}, fmt.Errorf("update order status: %w", err)
	}
	return updatedAt, nil
}

type PGUserOperationRepository struct {
	pool *pgxpool.Pool
}

func NewPGUserOperationRepository(pool *pgxpool.Pool) *PGUserOperationRepository {
	return &PGUserOperationRepository{pool: pool}
}

func (r *PGUserOperationRepository) GetLastOperation(ctx context.Context, userID uuid.UUID, opType domain.OperationType) (*domain.UserOperation, error) {
	q := querier(ctx, r.pool)
	var op domain.UserOperation
	var typ string
	err := q.QueryRow(ctx, `
		SELECT id, user_id, operation_type, created_at
		FROM user_operations
		WHERE user_id = $1 AND operation_type = $2
		ORDER BY created_at DESC
		LIMIT 1
	`, userID, string(opType)).Scan(&op.ID, &op.UserID, &typ, &op.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get last user operation: %w", err)
	}
	op.OperationType = domain.OperationType(typ)
	return &op, nil
}

func (r *PGUserOperationRepository) Record(ctx context.Context, op *domain.UserOperation) error {
	q := querier(ctx, r.pool)
	err := q.QueryRow(ctx, `
		INSERT INTO user_operations (id, user_id, operation_type)
		VALUES ($1, $2, $3)
		RETURNING created_at
	`, op.ID, op.UserID, string(op.OperationType)).Scan(&op.CreatedAt)
	if err != nil {
		return fmt.Errorf("record user operation: %w", err)
	}
	return nil
}
