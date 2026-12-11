package domain_test

import (
	"testing"

	"github.com/shopspring/decimal"

	"marketplace/internal/domain"
)

func TestOrderStateMachineAllPairs(t *testing.T) {
	allStatuses := []domain.OrderStatus{
		domain.OrderStatusCreated,
		domain.OrderStatusPaymentPending,
		domain.OrderStatusPaid,
		domain.OrderStatusShipped,
		domain.OrderStatusCompleted,
		domain.OrderStatusCanceled,
	}

	allowed := map[[2]domain.OrderStatus]bool{
		{domain.OrderStatusCreated, domain.OrderStatusPaymentPending}: true,
		{domain.OrderStatusCreated, domain.OrderStatusCanceled}:       true,
		{domain.OrderStatusPaymentPending, domain.OrderStatusPaid}:    true,
		{domain.OrderStatusPaymentPending, domain.OrderStatusCanceled}: true,
		{domain.OrderStatusPaid, domain.OrderStatusShipped}:           true,
		{domain.OrderStatusShipped, domain.OrderStatusCompleted}:      true,
	}

	for _, from := range allStatuses {
		for _, to := range allStatuses {
			got := domain.CanTransition(from, to)
			want := allowed[[2]domain.OrderStatus{from, to}]
			if got != want {
				t.Errorf("CanTransition(%s, %s) = %v, want %v", from, to, got, want)
			}
		}
	}
}

func TestOrderStatusHelpers(t *testing.T) {
	cases := []struct {
		status    domain.OrderStatus
		isActive  bool
		canCancel bool
		canUpdate bool
	}{
		{domain.OrderStatusCreated, true, true, true},
		{domain.OrderStatusPaymentPending, true, true, false},
		{domain.OrderStatusPaid, false, false, false},
		{domain.OrderStatusShipped, false, false, false},
		{domain.OrderStatusCompleted, false, false, false},
		{domain.OrderStatusCanceled, false, false, false},
	}

	for _, tc := range cases {
		if got := domain.IsActiveOrderStatus(tc.status); got != tc.isActive {
			t.Errorf("IsActiveOrderStatus(%s) = %v, want %v", tc.status, got, tc.isActive)
		}
		if got := domain.CanCancelOrder(tc.status); got != tc.canCancel {
			t.Errorf("CanCancelOrder(%s) = %v, want %v", tc.status, got, tc.canCancel)
		}
		if got := domain.CanUpdateOrder(tc.status); got != tc.canUpdate {
			t.Errorf("CanUpdateOrder(%s) = %v, want %v", tc.status, got, tc.canUpdate)
		}
	}
}

func TestCalculatePromoDiscount(t *testing.T) {
	tests := []struct {
		name     string
		subtotal string
		promo    domain.PromoCode
		want     string
	}{
		{
			name:     "percentage 10%",
			subtotal: "1000.00",
			promo: domain.PromoCode{
				DiscountType:  domain.DiscountTypePercentage,
				DiscountValue: decimal.RequireFromString("10"),
			},
			want: "100.00",
		},
		{
			name:     "percentage exactly 70% is allowed",
			subtotal: "1000.00",
			promo: domain.PromoCode{
				DiscountType:  domain.DiscountTypePercentage,
				DiscountValue: decimal.RequireFromString("70"),
			},
			want: "700.00",
		},
		{
			name:     "percentage 70.01% exceeds 70% cap -> discount 0 (100% price)",
			subtotal: "1000.00",
			promo: domain.PromoCode{
				DiscountType:  domain.DiscountTypePercentage,
				DiscountValue: decimal.RequireFromString("70.01"),
			},
			want: "0.00",
		},
		{
			name:     "percentage 85% exceeds 70% cap -> discount 0",
			subtotal: "500.00",
			promo: domain.PromoCode{
				DiscountType:  domain.DiscountTypePercentage,
				DiscountValue: decimal.RequireFromString("85"),
			},
			want: "0.00",
		},
		{
			name:     "percentage fractional rounding",
			subtotal: "99.99",
			promo: domain.PromoCode{
				DiscountType:  domain.DiscountTypePercentage,
				DiscountValue: decimal.RequireFromString("15"),
			},
			want: "15.00",
		},
		{
			name:     "fixed amount below subtotal",
			subtotal: "250.00",
			promo: domain.PromoCode{
				DiscountType:  domain.DiscountTypeFixedAmount,
				DiscountValue: decimal.RequireFromString("50.00"),
			},
			want: "50.00",
		},
		{
			name:     "fixed amount exceeding subtotal is capped at subtotal",
			subtotal: "120.50",
			promo: domain.PromoCode{
				DiscountType:  domain.DiscountTypeFixedAmount,
				DiscountValue: decimal.RequireFromString("500.00"),
			},
			want: "120.50",
		},
		{
			name:     "zero subtotal yields zero discount",
			subtotal: "0.00",
			promo: domain.PromoCode{
				DiscountType:  domain.DiscountTypeFixedAmount,
				DiscountValue: decimal.RequireFromString("10.00"),
			},
			want: "0.00",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := domain.CalculatePromoDiscount(decimal.RequireFromString(tc.subtotal), tc.promo)
			want := decimal.RequireFromString(tc.want)
			if !got.Equal(want) {
				t.Fatalf("CalculatePromoDiscount() = %s, want %s", got.StringFixed(2), want.StringFixed(2))
			}
		})
	}
}
