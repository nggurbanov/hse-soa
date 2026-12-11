package domain

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"marketplace/internal/generated"
)

// AppError represents a domain or API error mapped directly to the OpenAPI ErrorResponse contract.
type AppError struct {
	HTTPStatus int
	Code       generated.ErrorCode
	Message    string
	Details    map[string]any
	Err        error
}

func (e *AppError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.Err)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *AppError) Unwrap() error {
	return e.Err
}

// ToErrorResponse converts the AppError to the generated OpenAPI ErrorResponse DTO.
func (e *AppError) ToErrorResponse() generated.ErrorResponse {
	resp := generated.ErrorResponse{
		ErrorCode: e.Code,
		Message:   e.Message,
	}
	if len(e.Details) > 0 {
		d := e.Details
		resp.Details = &d
	}
	return resp
}

// AsAppError extracts an *AppError from an error chain.
func AsAppError(err error) (*AppError, bool) {
	var appErr *AppError
	if errors.As(err, &appErr) {
		return appErr, true
	}
	return nil, false
}

func ErrProductNotFound(id uuid.UUID) *AppError {
	return &AppError{
		HTTPStatus: http.StatusNotFound,
		Code:       generated.PRODUCTNOTFOUND,
		Message:    "product not found",
		Details:    map[string]any{"product_id": id.String()},
	}
}

func ErrProductInactive(id uuid.UUID, status ProductStatus) *AppError {
	return &AppError{
		HTTPStatus: http.StatusConflict,
		Code:       generated.PRODUCTINACTIVE,
		Message:    "product is not active",
		Details: map[string]any{
			"product_id": id.String(),
			"status":     string(status),
		},
	}
}

func ErrOrderNotFound(id uuid.UUID) *AppError {
	return &AppError{
		HTTPStatus: http.StatusNotFound,
		Code:       generated.ORDERNOTFOUND,
		Message:    "order not found",
		Details:    map[string]any{"order_id": id.String()},
	}
}

func ErrOrderLimitExceeded(op OperationType, retryAfterSeconds int) *AppError {
	return &AppError{
		HTTPStatus: http.StatusTooManyRequests,
		Code:       generated.ORDERLIMITEXCEEDED,
		Message:    "order operation rate limit exceeded",
		Details: map[string]any{
			"operation":           string(op),
			"retry_after_seconds": retryAfterSeconds,
		},
	}
}

func ErrOrderHasActive(activeOrderID uuid.UUID) *AppError {
	return &AppError{
		HTTPStatus: http.StatusConflict,
		Code:       generated.ORDERHASACTIVE,
		Message:    "user already has an active order",
		Details:    map[string]any{"active_order_id": activeOrderID.String()},
	}
}

func ErrInvalidStateTransition(from, to OrderStatus) *AppError {
	return &AppError{
		HTTPStatus: http.StatusConflict,
		Code:       generated.INVALIDSTATETRANSITION,
		Message:    fmt.Sprintf("invalid order state transition from %s to %s", from, to),
		Details: map[string]any{
			"from": string(from),
			"to":   string(to),
		},
	}
}

func ErrInvalidOrderState(current OrderStatus, allowed []OrderStatus, action string) *AppError {
	allowedStr := make([]string, len(allowed))
	for i, s := range allowed {
		allowedStr[i] = string(s)
	}
	return &AppError{
		HTTPStatus: http.StatusConflict,
		Code:       generated.INVALIDSTATETRANSITION,
		Message:    fmt.Sprintf("cannot %s order in status %s", action, current),
		Details: map[string]any{
			"current_status":   string(current),
			"allowed_statuses": allowedStr,
		},
	}
}

func ErrInsufficientStock(shortages []StockShortage) *AppError {
	items := make([]map[string]any, len(shortages))
	for i, s := range shortages {
		items[i] = map[string]any{
			"product_id": s.ProductID.String(),
			"requested":  s.Requested,
			"available":  s.Available,
		}
	}
	return &AppError{
		HTTPStatus: http.StatusConflict,
		Code:       generated.INSUFFICIENTSTOCK,
		Message:    "insufficient stock for one or more products",
		Details:    map[string]any{"items": items},
	}
}

func ErrPromoCodeInvalid(reason string) *AppError {
	return &AppError{
		HTTPStatus: http.StatusUnprocessableEntity,
		Code:       generated.PROMOCODEINVALID,
		Message:    "promo code is invalid or cannot be used",
		Details:    map[string]any{"reason": reason},
	}
}

func ErrPromoCodeMinAmount(minAmount, subtotal decimal.Decimal) *AppError {
	return &AppError{
		HTTPStatus: http.StatusUnprocessableEntity,
		Code:       generated.PROMOCODEMINAMOUNT,
		Message:    "order subtotal is below promo code minimum amount",
		Details: map[string]any{
			"min_order_amount": minAmount.InexactFloat64(),
			"subtotal":         subtotal.InexactFloat64(),
		},
	}
}

func ErrOrderOwnershipViolation() *AppError {
	return &AppError{
		HTTPStatus: http.StatusForbidden,
		Code:       generated.ORDEROWNERSHIPVIOLATION,
		Message:    "order belongs to another user",
	}
}

func ErrValidation(message string, details map[string]any) *AppError {
	return &AppError{
		HTTPStatus: http.StatusBadRequest,
		Code:       generated.VALIDATIONERROR,
		Message:    message,
		Details:    details,
	}
}

func ErrTokenExpired() *AppError {
	return &AppError{
		HTTPStatus: http.StatusUnauthorized,
		Code:       generated.TOKENEXPIRED,
		Message:    "access token has expired",
	}
}

func ErrTokenInvalid(reason string) *AppError {
	msg := "invalid access token"
	if reason != "" {
		msg = reason
	}
	return &AppError{
		HTTPStatus: http.StatusUnauthorized,
		Code:       generated.TOKENINVALID,
		Message:    msg,
	}
}

func ErrRefreshTokenInvalid(reason string) *AppError {
	msg := "invalid or revoked refresh token"
	if reason != "" {
		msg = reason
	}
	return &AppError{
		HTTPStatus: http.StatusUnauthorized,
		Code:       generated.REFRESHTOKENINVALID,
		Message:    msg,
	}
}

func ErrAccessDenied(reason string) *AppError {
	msg := "access denied"
	if reason != "" {
		msg = reason
	}
	return &AppError{
		HTTPStatus: http.StatusForbidden,
		Code:       generated.ACCESSDENIED,
		Message:    msg,
	}
}

func ErrInvalidCredentials() *AppError {
	return &AppError{
		HTTPStatus: http.StatusUnauthorized,
		Code:       generated.INVALIDCREDENTIALS,
		Message:    "invalid email or password",
	}
}

func ErrUserAlreadyExists(email string) *AppError {
	return &AppError{
		HTTPStatus: http.StatusConflict,
		Code:       generated.USERALREADYEXISTS,
		Message:    "user with this email already exists",
		Details:    map[string]any{"email": email},
	}
}

func ErrPromoCodeAlreadyExists(code string) *AppError {
	return &AppError{
		HTTPStatus: http.StatusConflict,
		Code:       generated.PROMOCODEALREADYEXISTS,
		Message:    "promo code already exists",
		Details:    map[string]any{"code": code},
	}
}

func ErrInternal(err error) *AppError {
	return &AppError{
		HTTPStatus: http.StatusInternalServerError,
		Code:       generated.INTERNALERROR,
		Message:    "internal server error",
		Err:        err,
	}
}
