package auth

import (
	"strings"

	"marketplace/internal/domain"
)

// operationRoles defines the exact RBAC access matrix per lowercase OpenAPI operationId.
// Matching case-insensitively supports both raw OpenAPI YAML camelCase IDs (`createProduct`)
// and oapi-codegen's PascalCased embedded spec IDs (`CreateProduct`).
// Object-level ownership (SELLER's own products, USER's own orders) is additionally enforced in services.
var operationRoles = map[string]map[domain.UserRole]bool{
	// Products
	"createproduct": {
		domain.RoleSeller: true,
		domain.RoleAdmin:  true,
	},
	"listproducts": {
		domain.RoleUser:   true,
		domain.RoleSeller: true,
		domain.RoleAdmin:  true,
	},
	"getproductbyid": {
		domain.RoleUser:   true,
		domain.RoleSeller: true,
		domain.RoleAdmin:  true,
	},
	"updateproduct": {
		domain.RoleSeller: true,
		domain.RoleAdmin:  true,
	},
	"deleteproduct": {
		domain.RoleSeller: true,
		domain.RoleAdmin:  true,
	},

	// Orders (SELLER is forbidden from all order endpoints)
	"createorder": {
		domain.RoleUser:  true,
		domain.RoleAdmin: true,
	},
	"getorderbyid": {
		domain.RoleUser:  true,
		domain.RoleAdmin: true,
	},
	"updateorder": {
		domain.RoleUser:  true,
		domain.RoleAdmin: true,
	},
	"cancelorder": {
		domain.RoleUser:  true,
		domain.RoleAdmin: true,
	},
	"transitionorderstatus": {
		domain.RoleAdmin: true,
	},

	// Promo codes
	"createpromocode": {
		domain.RoleSeller: true,
		domain.RoleAdmin:  true,
	},
}

// IsOperationAllowed reports whether role is permitted to call the given OpenAPI operationId.
func IsOperationAllowed(operationID string, role domain.UserRole) bool {
	allowed, ok := operationRoles[strings.ToLower(operationID)]
	if !ok {
		return false
	}
	return allowed[role]
}
