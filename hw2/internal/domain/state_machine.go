package domain

var allowedTransitions = map[OrderStatus]map[OrderStatus]bool{
	OrderStatusCreated: {
		OrderStatusPaymentPending: true,
		OrderStatusCanceled:       true,
	},
	OrderStatusPaymentPending: {
		OrderStatusPaid:     true,
		OrderStatusCanceled: true,
	},
	OrderStatusPaid: {
		OrderStatusShipped: true,
	},
	OrderStatusShipped: {
		OrderStatusCompleted: true,
	},
	OrderStatusCompleted: {},
	OrderStatusCanceled:  {},
}

// CanTransition reports whether transitioning an order from `from` to `to` is valid.
func CanTransition(from, to OrderStatus) bool {
	targets, ok := allowedTransitions[from]
	if !ok {
		return false
	}
	return targets[to]
}

// IsActiveOrderStatus reports whether an order blocks creating a new order.
func IsActiveOrderStatus(status OrderStatus) bool {
	return status == OrderStatusCreated || status == OrderStatusPaymentPending
}

// CanCancelOrder reports whether an order in the given status can be canceled.
func CanCancelOrder(status OrderStatus) bool {
	return CanTransition(status, OrderStatusCanceled)
}

// CanUpdateOrder reports whether an order in the given status can have its items updated.
func CanUpdateOrder(status OrderStatus) bool {
	return status == OrderStatusCreated
}
