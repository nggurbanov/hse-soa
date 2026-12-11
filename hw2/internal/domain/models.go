package domain

import (
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

type UserRole string

const (
	RoleUser   UserRole = "USER"
	RoleSeller UserRole = "SELLER"
	RoleAdmin  UserRole = "ADMIN"
)

type ProductStatus string

const (
	ProductStatusActive   ProductStatus = "ACTIVE"
	ProductStatusInactive ProductStatus = "INACTIVE"
	ProductStatusArchived ProductStatus = "ARCHIVED"
)

type OrderStatus string

const (
	OrderStatusCreated        OrderStatus = "CREATED"
	OrderStatusPaymentPending OrderStatus = "PAYMENT_PENDING"
	OrderStatusPaid           OrderStatus = "PAID"
	OrderStatusShipped        OrderStatus = "SHIPPED"
	OrderStatusCompleted      OrderStatus = "COMPLETED"
	OrderStatusCanceled       OrderStatus = "CANCELED"
)

type DiscountType string

const (
	DiscountTypePercentage  DiscountType = "PERCENTAGE"
	DiscountTypeFixedAmount DiscountType = "FIXED_AMOUNT"
)

type OperationType string

const (
	OperationCreateOrder OperationType = "CREATE_ORDER"
	OperationUpdateOrder OperationType = "UPDATE_ORDER"
)

type User struct {
	ID           uuid.UUID
	Email        string
	PasswordHash string
	Role         UserRole
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type RefreshToken struct {
	ID        uuid.UUID
	UserID    uuid.UUID
	TokenHash string
	ExpiresAt time.Time
	RevokedAt *time.Time
	CreatedAt time.Time
}

type Product struct {
	ID          uuid.UUID
	Name        string
	Description *string
	Price       decimal.Decimal
	Stock       int
	Category    string
	Status      ProductStatus
	SellerID    uuid.UUID
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type ProductFilter struct {
	Page     int
	Size     int
	Status   *ProductStatus
	Category *string
}

type PromoCode struct {
	ID             uuid.UUID
	Code           string
	DiscountType   DiscountType
	DiscountValue  decimal.Decimal
	MinOrderAmount decimal.Decimal
	MaxUses        int
	CurrentUses    int
	ValidFrom      time.Time
	ValidUntil     time.Time
	Active         bool
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

type Order struct {
	ID             uuid.UUID
	UserID         uuid.UUID
	Status         OrderStatus
	PromoCodeID    *uuid.UUID
	PromoCode      *string
	TotalAmount    decimal.Decimal
	DiscountAmount decimal.Decimal
	Items          []OrderItem
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

type OrderItem struct {
	ID           uuid.UUID
	OrderID      uuid.UUID
	ProductID    uuid.UUID
	Quantity     int
	PriceAtOrder decimal.Decimal
}

type OrderItemInput struct {
	ProductID uuid.UUID
	Quantity  int
}

type UserOperation struct {
	ID            uuid.UUID
	UserID        uuid.UUID
	OperationType OperationType
	CreatedAt     time.Time
}

type StockShortage struct {
	ProductID uuid.UUID
	Requested int
	Available int
}

var (
	hundred    = decimal.NewFromInt(100)
	maxPctCap  = decimal.NewFromInt(70)
)

// CalculatePromoDiscount computes the promo code discount for a given order subtotal.
// Rules:
//   - PERCENTAGE: discount = subtotal * discount_value / 100.
//     If discount exceeds 70% of subtotal (i.e. discount_value > 70), discount is 0 (price stays 100%).
//   - FIXED_AMOUNT: discount = min(discount_value, subtotal).
func CalculatePromoDiscount(subtotal decimal.Decimal, promo PromoCode) decimal.Decimal {
	if subtotal.LessThanOrEqual(decimal.Zero) {
		return decimal.Zero
	}

	switch promo.DiscountType {
	case DiscountTypePercentage:
		if promo.DiscountValue.GreaterThan(maxPctCap) {
			return decimal.Zero
		}
		discount := subtotal.Mul(promo.DiscountValue).Div(hundred).Round(2)
		if discount.GreaterThan(subtotal) {
			return subtotal.Round(2)
		}
		return discount
	case DiscountTypeFixedAmount:
		discount := promo.DiscountValue.Round(2)
		if discount.GreaterThan(subtotal) {
			return subtotal.Round(2)
		}
		return discount
	default:
		return decimal.Zero
	}
}
