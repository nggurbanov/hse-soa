package service

import (
	"context"
	"errors"
	"math"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"marketplace/internal/auth"
	"marketplace/internal/domain"
	"marketplace/internal/repository"
)

type OrderService struct {
	tx        repository.Transactor
	users     repository.UserRepository
	products  repository.ProductRepository
	orders    repository.OrderRepository
	promos    repository.PromoCodeRepository
	userOps   repository.UserOperationRepository
	rateLimit time.Duration
	now       func() time.Time
}

func NewOrderService(
	tx repository.Transactor,
	users repository.UserRepository,
	products repository.ProductRepository,
	orders repository.OrderRepository,
	promos repository.PromoCodeRepository,
	userOps repository.UserOperationRepository,
	rateLimit time.Duration,
) *OrderService {
	return &OrderService{
		tx:        tx,
		users:     users,
		products:  products,
		orders:    orders,
		promos:    promos,
		userOps:   userOps,
		rateLimit: rateLimit,
		now:       time.Now,
	}
}

func (s *OrderService) WithClock(now func() time.Time) *OrderService {
	s.now = now
	return s
}

func (s *OrderService) CreateOrder(
	ctx context.Context,
	caller auth.Claims,
	rawItems []domain.OrderItemInput,
	promoCode *string,
) (*domain.Order, error) {
	now := s.now().UTC()
	aggregated, sortedIDs := aggregateItems(rawItems)

	var created *domain.Order
	err := s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		// Lock user row first to serialize concurrent order creation by the same user
		// (consistent global lock order: users -> orders -> products(sorted) -> promo_codes).
		if err := s.users.LockByID(txCtx, caller.UserID); err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return domain.ErrTokenInvalid("user does not exist")
			}
			return domain.ErrInternal(err)
		}

		// 1. Check CREATE_ORDER rate limit.
		if err := s.checkRateLimit(txCtx, caller.UserID, domain.OperationCreateOrder, now); err != nil {
			return err
		}

		// 2. Check no active order in CREATED or PAYMENT_PENDING.
		if activeID, hasActive, err := s.orders.HasActiveOrder(txCtx, caller.UserID); err != nil {
			return domain.ErrInternal(err)
		} else if hasActive {
			return domain.ErrOrderHasActive(activeID)
		}

		// 3. Lock products in ascending UUID order (deadlock-free) and verify existence & ACTIVE status.
		lockedProducts, err := s.products.GetByIDsForUpdate(txCtx, sortedIDs)
		if err != nil {
			return domain.ErrInternal(err)
		}
		for _, pid := range sortedIDs {
			p, ok := lockedProducts[pid]
			if !ok {
				return domain.ErrProductNotFound(pid)
			}
			if p.Status != domain.ProductStatusActive {
				return domain.ErrProductInactive(p.ID, p.Status)
			}
		}

		// 4. Verify stock for ALL requested items and report every shortage at once.
		var shortages []domain.StockShortage
		for _, pid := range sortedIDs {
			reqQty := aggregated[pid]
			p := lockedProducts[pid]
			if p.Stock < reqQty {
				shortages = append(shortages, domain.StockShortage{
					ProductID: pid,
					Requested: reqQty,
					Available: p.Stock,
				})
			}
		}
		if len(shortages) > 0 {
			return domain.ErrInsufficientStock(shortages)
		}

		// 5. Reserve stock and snapshot price_at_order.
		orderID := uuid.New()
		orderItems := make([]domain.OrderItem, 0, len(sortedIDs))
		subtotal := decimal.Zero
		for _, pid := range sortedIDs {
			reqQty := aggregated[pid]
			p := lockedProducts[pid]
			newStock := p.Stock - reqQty
			if err := s.products.UpdateStock(txCtx, pid, newStock); err != nil {
				return domain.ErrInternal(err)
			}
			p.Stock = newStock

			orderItems = append(orderItems, domain.OrderItem{
				ID:           uuid.New(),
				OrderID:      orderID,
				ProductID:    pid,
				Quantity:     reqQty,
				PriceAtOrder: p.Price,
			})
			subtotal = subtotal.Add(p.Price.Mul(decimal.NewFromInt(int64(reqQty))))
		}
		subtotal = subtotal.Round(2)

		// 6. Apply optional promo code with FOR UPDATE lock.
		discount := decimal.Zero
		var appliedPromoID *uuid.UUID
		var appliedPromoCode *string
		if promoCode != nil && *promoCode != "" {
			promo, err := s.promos.GetByCodeForUpdate(txCtx, *promoCode)
			if err != nil {
				if errors.Is(err, repository.ErrNotFound) {
					return domain.ErrPromoCodeInvalid("promo code not found")
				}
				return domain.ErrInternal(err)
			}
			if !promo.Active {
				return domain.ErrPromoCodeInvalid("promo code is not active")
			}
			if promo.CurrentUses >= promo.MaxUses {
				return domain.ErrPromoCodeInvalid("promo code usage limit exceeded")
			}
			if now.Before(promo.ValidFrom) || now.After(promo.ValidUntil) {
				return domain.ErrPromoCodeInvalid("promo code is outside its valid time window")
			}
			if subtotal.LessThan(promo.MinOrderAmount) {
				return domain.ErrPromoCodeMinAmount(promo.MinOrderAmount, subtotal)
			}

			discount = domain.CalculatePromoDiscount(subtotal, *promo)
			if err := s.promos.UpdateCurrentUses(txCtx, promo.ID, promo.CurrentUses+1); err != nil {
				return domain.ErrInternal(err)
			}
			pid := promo.ID
			code := promo.Code
			appliedPromoID = &pid
			appliedPromoCode = &code
		}

		totalAmount := subtotal.Sub(discount).Round(2)

		// 7. Record CREATE_ORDER operation and insert order + items.
		if err := s.userOps.Record(txCtx, &domain.UserOperation{
			ID:            uuid.New(),
			UserID:        caller.UserID,
			OperationType: domain.OperationCreateOrder,
			CreatedAt:     now,
		}); err != nil {
			return domain.ErrInternal(err)
		}

		order := &domain.Order{
			ID:             orderID,
			UserID:         caller.UserID,
			Status:         domain.OrderStatusCreated,
			PromoCodeID:    appliedPromoID,
			PromoCode:      appliedPromoCode,
			TotalAmount:    totalAmount,
			DiscountAmount: discount,
			Items:          orderItems,
		}
		if err := s.orders.Create(txCtx, order); err != nil {
			return domain.ErrInternal(err)
		}

		created = order
		return nil
	})
	if err != nil {
		return nil, err
	}
	return created, nil
}

func (s *OrderService) GetOrderByID(ctx context.Context, caller auth.Claims, orderID uuid.UUID) (*domain.Order, error) {
	order, err := s.orders.GetByID(ctx, orderID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, domain.ErrOrderNotFound(orderID)
		}
		return nil, domain.ErrInternal(err)
	}
	if caller.Role != domain.RoleAdmin && order.UserID != caller.UserID {
		return nil, domain.ErrOrderOwnershipViolation()
	}
	return order, nil
}

func (s *OrderService) UpdateOrder(
	ctx context.Context,
	caller auth.Claims,
	orderID uuid.UUID,
	rawItems []domain.OrderItemInput,
) (*domain.Order, error) {
	now := s.now().UTC()
	newAggregated, newSortedIDs := aggregateItems(rawItems)

	var updated *domain.Order
	err := s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		// Consistent lock order: users -> orders -> products(sorted) -> promo_codes.
		if err := s.users.LockByID(txCtx, caller.UserID); err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return domain.ErrTokenInvalid("user does not exist")
			}
			return domain.ErrInternal(err)
		}

		order, err := s.orders.GetByIDForUpdate(txCtx, orderID)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return domain.ErrOrderNotFound(orderID)
			}
			return domain.ErrInternal(err)
		}

		// 1. Ownership check (unless ADMIN).
		if caller.Role != domain.RoleAdmin && order.UserID != caller.UserID {
			return domain.ErrOrderOwnershipViolation()
		}

		// 2. State must be CREATED.
		if !domain.CanUpdateOrder(order.Status) {
			return domain.ErrInvalidOrderState(
				order.Status,
				[]domain.OrderStatus{domain.OrderStatusCreated},
				"update",
			)
		}

		// 3. Check UPDATE_ORDER rate limit.
		if err := s.checkRateLimit(txCtx, caller.UserID, domain.OperationUpdateOrder, now); err != nil {
			return err
		}

		// 4. Lock union of old and new product IDs in sorted UUID order, restore old stock.
		unionSet := make(map[uuid.UUID]struct{}, len(order.Items)+len(newSortedIDs))
		for _, it := range order.Items {
			unionSet[it.ProductID] = struct{}{}
		}
		for _, pid := range newSortedIDs {
			unionSet[pid] = struct{}{}
		}
		unionIDs := sortedUUIDKeys(unionSet)

		lockedProducts, err := s.products.GetByIDsForUpdate(txCtx, unionIDs)
		if err != nil {
			return domain.ErrInternal(err)
		}

		originalStock := make(map[uuid.UUID]int, len(lockedProducts))
		for pid, p := range lockedProducts {
			originalStock[pid] = p.Stock
		}

		for _, oldItem := range order.Items {
			if p, ok := lockedProducts[oldItem.ProductID]; ok {
				p.Stock += oldItem.Quantity
			}
		}

		// 5. Validate new items (existence, ACTIVE, sufficient stock against restored levels).
		for _, pid := range newSortedIDs {
			p, ok := lockedProducts[pid]
			if !ok {
				return domain.ErrProductNotFound(pid)
			}
			if p.Status != domain.ProductStatusActive {
				return domain.ErrProductInactive(p.ID, p.Status)
			}
		}

		var shortages []domain.StockShortage
		for _, pid := range newSortedIDs {
			reqQty := newAggregated[pid]
			p := lockedProducts[pid]
			if p.Stock < reqQty {
				shortages = append(shortages, domain.StockShortage{
					ProductID: pid,
					Requested: reqQty,
					Available: p.Stock,
				})
			}
		}
		if len(shortages) > 0 {
			return domain.ErrInsufficientStock(shortages)
		}

		// Deduct new stock, persist all changed stocks, build new order items, compute subtotal.
		newOrderItems := make([]domain.OrderItem, 0, len(newSortedIDs))
		subtotal := decimal.Zero
		for _, pid := range newSortedIDs {
			reqQty := newAggregated[pid]
			p := lockedProducts[pid]
			p.Stock -= reqQty

			newOrderItems = append(newOrderItems, domain.OrderItem{
				ID:           uuid.New(),
				OrderID:      order.ID,
				ProductID:    pid,
				Quantity:     reqQty,
				PriceAtOrder: p.Price,
			})
			subtotal = subtotal.Add(p.Price.Mul(decimal.NewFromInt(int64(reqQty))))
		}
		subtotal = subtotal.Round(2)

		for _, pid := range unionIDs {
			p, ok := lockedProducts[pid]
			if !ok {
				continue
			}
			if p.Stock != originalStock[pid] {
				if err := s.products.UpdateStock(txCtx, pid, p.Stock); err != nil {
					return domain.ErrInternal(err)
				}
			}
		}

		// 6. Re-evaluate existing promo code if present.
		discount := decimal.Zero
		if order.PromoCodeID != nil {
			promo, err := s.promos.GetByIDForUpdate(txCtx, *order.PromoCodeID)
			if err != nil {
				if errors.Is(err, repository.ErrNotFound) {
					order.PromoCodeID = nil
					order.PromoCode = nil
				} else {
					return domain.ErrInternal(err)
				}
			} else {
				promoValid := promo.Active &&
					!now.Before(promo.ValidFrom) &&
					!now.After(promo.ValidUntil) &&
					!subtotal.LessThan(promo.MinOrderAmount)

				if !promoValid {
					newUses := promo.CurrentUses - 1
					if newUses < 0 {
						newUses = 0
					}
					if err := s.promos.UpdateCurrentUses(txCtx, promo.ID, newUses); err != nil {
						return domain.ErrInternal(err)
					}
					order.PromoCodeID = nil
					order.PromoCode = nil
					discount = decimal.Zero
				} else {
					discount = domain.CalculatePromoDiscount(subtotal, *promo)
				}
			}
		}

		order.DiscountAmount = discount
		order.TotalAmount = subtotal.Sub(discount).Round(2)
		order.Items = newOrderItems

		// 7. Replace order_items, update order, record UPDATE_ORDER operation.
		if err := s.orders.ReplaceItems(txCtx, order.ID, newOrderItems); err != nil {
			return domain.ErrInternal(err)
		}
		if err := s.orders.Update(txCtx, order); err != nil {
			return domain.ErrInternal(err)
		}
		if err := s.userOps.Record(txCtx, &domain.UserOperation{
			ID:            uuid.New(),
			UserID:        caller.UserID,
			OperationType: domain.OperationUpdateOrder,
			CreatedAt:     now,
		}); err != nil {
			return domain.ErrInternal(err)
		}

		updated = order
		return nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func (s *OrderService) CancelOrder(ctx context.Context, caller auth.Claims, orderID uuid.UUID) (*domain.Order, error) {
	var canceled *domain.Order
	err := s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		order, err := s.orders.GetByIDForUpdate(txCtx, orderID)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return domain.ErrOrderNotFound(orderID)
			}
			return domain.ErrInternal(err)
		}

		// 1. Ownership check (unless ADMIN).
		if caller.Role != domain.RoleAdmin && order.UserID != caller.UserID {
			return domain.ErrOrderOwnershipViolation()
		}

		// 2. State must be CREATED or PAYMENT_PENDING.
		if !domain.CanCancelOrder(order.Status) {
			return domain.ErrInvalidOrderState(
				order.Status,
				[]domain.OrderStatus{domain.OrderStatusCreated, domain.OrderStatusPaymentPending},
				"cancel",
			)
		}

		if err := s.cancelOrderInTx(txCtx, order); err != nil {
			return err
		}
		canceled = order
		return nil
	})
	if err != nil {
		return nil, err
	}
	return canceled, nil
}

// TransitionOrderStatus advances an order along the allowed state graph (ADMIN-only).
func (s *OrderService) TransitionOrderStatus(
	ctx context.Context,
	orderID uuid.UUID,
	targetStatus domain.OrderStatus,
) (*domain.Order, error) {
	var updated *domain.Order
	err := s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		order, err := s.orders.GetByIDForUpdate(txCtx, orderID)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return domain.ErrOrderNotFound(orderID)
			}
			return domain.ErrInternal(err)
		}

		if !domain.CanTransition(order.Status, targetStatus) {
			return domain.ErrInvalidStateTransition(order.Status, targetStatus)
		}

		if targetStatus == domain.OrderStatusCanceled {
			if err := s.cancelOrderInTx(txCtx, order); err != nil {
				return err
			}
			updated = order
			return nil
		}

		updatedAt, err := s.orders.UpdateStatus(txCtx, order.ID, targetStatus)
		if err != nil {
			return domain.ErrInternal(err)
		}
		order.Status = targetStatus
		order.UpdatedAt = updatedAt
		updated = order
		return nil
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func (s *OrderService) cancelOrderInTx(txCtx context.Context, order *domain.Order) error {
	// 3. Restore stock for all items (sorted FOR UPDATE).
	idSet := make(map[uuid.UUID]struct{}, len(order.Items))
	for _, it := range order.Items {
		idSet[it.ProductID] = struct{}{}
	}
	sortedIDs := sortedUUIDKeys(idSet)

	lockedProducts, err := s.products.GetByIDsForUpdate(txCtx, sortedIDs)
	if err != nil {
		return domain.ErrInternal(err)
	}
	for _, it := range order.Items {
		if p, ok := lockedProducts[it.ProductID]; ok {
			p.Stock += it.Quantity
		}
	}
	for _, pid := range sortedIDs {
		if p, ok := lockedProducts[pid]; ok {
			if err := s.products.UpdateStock(txCtx, pid, p.Stock); err != nil {
				return domain.ErrInternal(err)
			}
		}
	}

	// 4. Decrement promo code uses if applied.
	if order.PromoCodeID != nil {
		promo, err := s.promos.GetByIDForUpdate(txCtx, *order.PromoCodeID)
		if err != nil && !errors.Is(err, repository.ErrNotFound) {
			return domain.ErrInternal(err)
		}
		if promo != nil {
			newUses := promo.CurrentUses - 1
			if newUses < 0 {
				newUses = 0
			}
			if err := s.promos.UpdateCurrentUses(txCtx, promo.ID, newUses); err != nil {
				return domain.ErrInternal(err)
			}
		}
	}

	// 5. Set order status = CANCELED.
	updatedAt, err := s.orders.UpdateStatus(txCtx, order.ID, domain.OrderStatusCanceled)
	if err != nil {
		return domain.ErrInternal(err)
	}
	order.Status = domain.OrderStatusCanceled
	order.UpdatedAt = updatedAt
	return nil
}

func (s *OrderService) checkRateLimit(
	txCtx context.Context,
	userID uuid.UUID,
	opType domain.OperationType,
	now time.Time,
) error {
	if s.rateLimit <= 0 {
		return nil
	}
	lastOp, err := s.userOps.GetLastOperation(txCtx, userID, opType)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil
		}
		return domain.ErrInternal(err)
	}
	elapsed := now.Sub(lastOp.CreatedAt)
	if elapsed < s.rateLimit {
		remaining := s.rateLimit - elapsed
		retrySec := int(math.Ceil(remaining.Seconds()))
		if retrySec < 1 {
			retrySec = 1
		}
		return domain.ErrOrderLimitExceeded(opType, retrySec)
	}
	return nil
}

func aggregateItems(rawItems []domain.OrderItemInput) (map[uuid.UUID]int, []uuid.UUID) {
	agg := make(map[uuid.UUID]int, len(rawItems))
	idSet := make(map[uuid.UUID]struct{}, len(rawItems))
	for _, it := range rawItems {
		agg[it.ProductID] += it.Quantity
		idSet[it.ProductID] = struct{}{}
	}
	return agg, sortedUUIDKeys(idSet)
}

func sortedUUIDKeys(set map[uuid.UUID]struct{}) []uuid.UUID {
	ids := make([]uuid.UUID, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		return ids[i].String() < ids[j].String()
	})
	return ids
}
