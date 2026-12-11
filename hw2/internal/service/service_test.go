package service_test

import (
	"context"
	"net/http"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"marketplace/internal/auth"
	"marketplace/internal/domain"
	"marketplace/internal/generated"
	"marketplace/internal/repository"
	"marketplace/internal/service"
)

// mockStore implements all repository interfaces in memory with full rollback semantics on WithinTx.
type mockStore struct {
	mu            sync.Mutex
	users         map[uuid.UUID]domain.User
	refreshTokens map[uuid.UUID]domain.RefreshToken
	products      map[uuid.UUID]domain.Product
	promos        map[uuid.UUID]domain.PromoCode
	orders        map[uuid.UUID]domain.Order
	userOps       []domain.UserOperation
	now           func() time.Time
}

func newMockStore(now func() time.Time) *mockStore {
	return &mockStore{
		users:         make(map[uuid.UUID]domain.User),
		refreshTokens: make(map[uuid.UUID]domain.RefreshToken),
		products:      make(map[uuid.UUID]domain.Product),
		promos:        make(map[uuid.UUID]domain.PromoCode),
		orders:        make(map[uuid.UUID]domain.Order),
		now:           now,
	}
}

type storeSnapshot struct {
	users         map[uuid.UUID]domain.User
	refreshTokens map[uuid.UUID]domain.RefreshToken
	products      map[uuid.UUID]domain.Product
	promos        map[uuid.UUID]domain.PromoCode
	orders        map[uuid.UUID]domain.Order
	userOps       []domain.UserOperation
}

func (s *mockStore) snapshot() storeSnapshot {
	snap := storeSnapshot{
		users:         make(map[uuid.UUID]domain.User, len(s.users)),
		refreshTokens: make(map[uuid.UUID]domain.RefreshToken, len(s.refreshTokens)),
		products:      make(map[uuid.UUID]domain.Product, len(s.products)),
		promos:        make(map[uuid.UUID]domain.PromoCode, len(s.promos)),
		orders:        make(map[uuid.UUID]domain.Order, len(s.orders)),
		userOps:       append([]domain.UserOperation(nil), s.userOps...),
	}
	for k, v := range s.users {
		snap.users[k] = v
	}
	for k, v := range s.refreshTokens {
		snap.refreshTokens[k] = v
	}
	for k, v := range s.products {
		snap.products[k] = v
	}
	for k, v := range s.promos {
		snap.promos[k] = v
	}
	for k, v := range s.orders {
		v.Items = append([]domain.OrderItem(nil), v.Items...)
		snap.orders[k] = v
	}
	return snap
}

func (s *mockStore) restore(snap storeSnapshot) {
	s.users = snap.users
	s.refreshTokens = snap.refreshTokens
	s.products = snap.products
	s.promos = snap.promos
	s.orders = snap.orders
	s.userOps = snap.userOps
}

func (s *mockStore) WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	s.mu.Lock()
	snap := s.snapshot()
	s.mu.Unlock()

	if err := fn(ctx); err != nil {
		s.mu.Lock()
		s.restore(snap)
		s.mu.Unlock()
		return err
	}
	return nil
}

// UserRepository
func (s *mockStore) Create(_ context.Context, user *domain.User) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, existing := range s.users {
		if existing.Email == user.Email {
			return repository.ErrConflict
		}
	}
	now := s.now().UTC()
	user.CreatedAt = now
	user.UpdatedAt = now
	s.users[user.ID] = *user
	return nil
}

func (s *mockStore) GetByEmail(_ context.Context, email string) (*domain.User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, u := range s.users {
		if u.Email == email {
			cp := u
			return &cp, nil
		}
	}
	return nil, repository.ErrNotFound
}

func (s *mockStore) GetByID(_ context.Context, id uuid.UUID) (*domain.User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.users[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	return &u, nil
}

func (s *mockStore) LockByID(_ context.Context, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.users[id]; !ok {
		return repository.ErrNotFound
	}
	return nil
}

// RefreshTokenRepository
type mockRefreshRepo struct{ s *mockStore }

func (r *mockRefreshRepo) Create(_ context.Context, tok *domain.RefreshToken) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	tok.CreatedAt = r.s.now().UTC()
	r.s.refreshTokens[tok.ID] = *tok
	return nil
}

func (r *mockRefreshRepo) GetByHashForUpdate(_ context.Context, hash string) (*domain.RefreshToken, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	for _, tok := range r.s.refreshTokens {
		if tok.TokenHash == hash {
			cp := tok
			return &cp, nil
		}
	}
	return nil, repository.ErrNotFound
}

func (r *mockRefreshRepo) Revoke(_ context.Context, id uuid.UUID, revokedAt time.Time) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	tok, ok := r.s.refreshTokens[id]
	if !ok {
		return repository.ErrNotFound
	}
	t := revokedAt
	tok.RevokedAt = &t
	r.s.refreshTokens[id] = tok
	return nil
}

// ProductRepository
type mockProductRepo struct{ s *mockStore }

func (r *mockProductRepo) Create(_ context.Context, p *domain.Product) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	now := r.s.now().UTC()
	p.CreatedAt = now
	p.UpdatedAt = now
	r.s.products[p.ID] = *p
	return nil
}

func (r *mockProductRepo) GetByID(_ context.Context, id uuid.UUID) (*domain.Product, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	p, ok := r.s.products[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	return &p, nil
}

func (r *mockProductRepo) List(_ context.Context, filter domain.ProductFilter) ([]domain.Product, int64, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	var filtered []domain.Product
	for _, p := range r.s.products {
		if filter.Status != nil && p.Status != *filter.Status {
			continue
		}
		if filter.Category != nil && p.Category != *filter.Category {
			continue
		}
		filtered = append(filtered, p)
	}
	sort.Slice(filtered, func(i, j int) bool {
		return filtered[i].ID.String() < filtered[j].ID.String()
	})
	total := int64(len(filtered))
	start := filter.Page * filter.Size
	if start >= len(filtered) {
		return []domain.Product{}, total, nil
	}
	end := start + filter.Size
	if end > len(filtered) {
		end = len(filtered)
	}
	return filtered[start:end], total, nil
}

func (r *mockProductRepo) Update(_ context.Context, p *domain.Product) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if _, ok := r.s.products[p.ID]; !ok {
		return repository.ErrNotFound
	}
	p.UpdatedAt = r.s.now().UTC()
	r.s.products[p.ID] = *p
	return nil
}

func (r *mockProductRepo) SoftDelete(_ context.Context, id uuid.UUID) (*domain.Product, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	p, ok := r.s.products[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	p.Status = domain.ProductStatusArchived
	p.UpdatedAt = r.s.now().UTC()
	r.s.products[id] = p
	return &p, nil
}

func (r *mockProductRepo) GetByIDsForUpdate(_ context.Context, ids []uuid.UUID) (map[uuid.UUID]*domain.Product, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	out := make(map[uuid.UUID]*domain.Product, len(ids))
	for _, id := range ids {
		if p, ok := r.s.products[id]; ok {
			cp := p
			out[id] = &cp
		}
	}
	return out, nil
}

func (r *mockProductRepo) UpdateStock(_ context.Context, id uuid.UUID, newStock int) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	p, ok := r.s.products[id]
	if !ok {
		return repository.ErrNotFound
	}
	p.Stock = newStock
	p.UpdatedAt = r.s.now().UTC()
	r.s.products[id] = p
	return nil
}

// PromoCodeRepository
type mockPromoRepo struct{ s *mockStore }

func (r *mockPromoRepo) Create(_ context.Context, promo *domain.PromoCode) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	for _, existing := range r.s.promos {
		if existing.Code == promo.Code {
			return repository.ErrConflict
		}
	}
	now := r.s.now().UTC()
	promo.CreatedAt = now
	promo.UpdatedAt = now
	r.s.promos[promo.ID] = *promo
	return nil
}

func (r *mockPromoRepo) GetByCodeForUpdate(_ context.Context, code string) (*domain.PromoCode, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	for _, p := range r.s.promos {
		if p.Code == code {
			cp := p
			return &cp, nil
		}
	}
	return nil, repository.ErrNotFound
}

func (r *mockPromoRepo) GetByIDForUpdate(_ context.Context, id uuid.UUID) (*domain.PromoCode, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	p, ok := r.s.promos[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	return &p, nil
}

func (r *mockPromoRepo) UpdateCurrentUses(_ context.Context, id uuid.UUID, currentUses int) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	p, ok := r.s.promos[id]
	if !ok {
		return repository.ErrNotFound
	}
	p.CurrentUses = currentUses
	p.UpdatedAt = r.s.now().UTC()
	r.s.promos[id] = p
	return nil
}

// OrderRepository
type mockOrderRepo struct{ s *mockStore }

func (r *mockOrderRepo) HasActiveOrder(_ context.Context, userID uuid.UUID) (uuid.UUID, bool, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	for _, o := range r.s.orders {
		if o.UserID == userID && domain.IsActiveOrderStatus(o.Status) {
			return o.ID, true, nil
		}
	}
	return uuid.Nil, false, nil
}

func (r *mockOrderRepo) Create(_ context.Context, order *domain.Order) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	now := r.s.now().UTC()
	order.CreatedAt = now
	order.UpdatedAt = now
	cp := *order
	cp.Items = append([]domain.OrderItem(nil), order.Items...)
	r.s.orders[order.ID] = cp
	return nil
}

func (r *mockOrderRepo) GetByID(_ context.Context, id uuid.UUID) (*domain.Order, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	o, ok := r.s.orders[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	cp := o
	cp.Items = append([]domain.OrderItem(nil), o.Items...)
	if cp.PromoCodeID != nil {
		if p, ok := r.s.promos[*cp.PromoCodeID]; ok {
			code := p.Code
			cp.PromoCode = &code
		}
	}
	return &cp, nil
}

func (r *mockOrderRepo) GetByIDForUpdate(ctx context.Context, id uuid.UUID) (*domain.Order, error) {
	return r.GetByID(ctx, id)
}

func (r *mockOrderRepo) Update(_ context.Context, order *domain.Order) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	existing, ok := r.s.orders[order.ID]
	if !ok {
		return repository.ErrNotFound
	}
	order.UpdatedAt = r.s.now().UTC()
	existing.PromoCodeID = order.PromoCodeID
	existing.PromoCode = order.PromoCode
	existing.TotalAmount = order.TotalAmount
	existing.DiscountAmount = order.DiscountAmount
	existing.UpdatedAt = order.UpdatedAt
	r.s.orders[order.ID] = existing
	return nil
}

func (r *mockOrderRepo) ReplaceItems(_ context.Context, orderID uuid.UUID, items []domain.OrderItem) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	existing, ok := r.s.orders[orderID]
	if !ok {
		return repository.ErrNotFound
	}
	existing.Items = append([]domain.OrderItem(nil), items...)
	r.s.orders[orderID] = existing
	return nil
}

func (r *mockOrderRepo) UpdateStatus(_ context.Context, id uuid.UUID, status domain.OrderStatus) (time.Time, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	existing, ok := r.s.orders[id]
	if !ok {
		return time.Time{}, repository.ErrNotFound
	}
	now := r.s.now().UTC()
	existing.Status = status
	existing.UpdatedAt = now
	r.s.orders[id] = existing
	return now, nil
}

// UserOperationRepository
type mockUserOpRepo struct{ s *mockStore }

func (r *mockUserOpRepo) GetLastOperation(_ context.Context, userID uuid.UUID, opType domain.OperationType) (*domain.UserOperation, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	var latest *domain.UserOperation
	for _, op := range r.s.userOps {
		if op.UserID == userID && op.OperationType == opType {
			if latest == nil || op.CreatedAt.After(latest.CreatedAt) {
				cp := op
				latest = &cp
			}
		}
	}
	if latest == nil {
		return nil, repository.ErrNotFound
	}
	return latest, nil
}

func (r *mockUserOpRepo) Record(_ context.Context, op *domain.UserOperation) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if op.CreatedAt.IsZero() {
		op.CreatedAt = r.s.now().UTC()
	}
	r.s.userOps = append(r.s.userOps, *op)
	return nil
}

func assertServiceErr(t *testing.T, err error, wantStatus int, wantCode generated.ErrorCode) *domain.AppError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error %s (%d), got nil", wantCode, wantStatus)
	}
	appErr, ok := domain.AsAppError(err)
	if !ok {
		t.Fatalf("expected *domain.AppError, got %T: %v", err, err)
	}
	if appErr.HTTPStatus != wantStatus || appErr.Code != wantCode {
		t.Fatalf("got (%d, %s), want (%d, %s)", appErr.HTTPStatus, appErr.Code, wantStatus, wantCode)
	}
	return appErr
}

func TestAuthServiceRegisterLoginAndRefreshRotation(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	store := newMockStore(clock)
	jwtMgr := auth.NewJWTManager("secret", 15*time.Minute, 7*24*time.Hour).WithClock(clock)
	authSvc := service.NewAuthService(store, store, &mockRefreshRepo{store}, jwtMgr).WithClock(clock)

	ctx := context.Background()
	reg, err := authSvc.Register(ctx, "Alice@Example.com", "StrongPass1!", nil)
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	if reg.User.Role != domain.RoleUser || reg.User.Email != "alice@example.com" {
		t.Fatalf("unexpected registered user: %+v", reg.User)
	}

	// Duplicate email -> 409 USER_ALREADY_EXISTS
	_, err = authSvc.Register(ctx, "alice@example.com", "StrongPass1!", nil)
	assertServiceErr(t, err, http.StatusConflict, generated.USERALREADYEXISTS)

	// Wrong password -> 401 INVALID_CREDENTIALS
	_, err = authSvc.Login(ctx, "alice@example.com", "WrongPass")
	assertServiceErr(t, err, http.StatusUnauthorized, generated.INVALIDCREDENTIALS)

	// Correct login succeeds
	loginRes, err := authSvc.Login(ctx, "alice@example.com", "StrongPass1!")
	if err != nil {
		t.Fatalf("Login failed: %v", err)
	}

	// Refresh rotates token
	now = now.Add(5 * time.Minute)
	refRes, err := authSvc.Refresh(ctx, loginRes.RefreshToken)
	if err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}
	if refRes.RefreshToken == loginRes.RefreshToken {
		t.Fatalf("expected rotated refresh token to differ from old token")
	}

	// Replaying revoked refresh token -> 401 REFRESH_TOKEN_INVALID
	_, err = authSvc.Refresh(ctx, loginRes.RefreshToken)
	assertServiceErr(t, err, http.StatusUnauthorized, generated.REFRESHTOKENINVALID)
}

func TestProductServiceOwnershipAndSoftDelete(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	store := newMockStore(func() time.Time { return now })
	productSvc := service.NewProductService(&mockProductRepo{store})

	ctx := context.Background()
	seller1 := auth.Claims{UserID: uuid.New(), Role: domain.RoleSeller}
	seller2 := auth.Claims{UserID: uuid.New(), Role: domain.RoleSeller}
	admin := auth.Claims{UserID: uuid.New(), Role: domain.RoleAdmin}

	prod, err := productSvc.Create(ctx, seller1, service.ProductInput{
		Name:     "Keyboard",
		Price:    decimal.RequireFromString("149.99"),
		Stock:    10,
		Category: "peripherals",
		Status:   domain.ProductStatusActive,
	})
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	// Seller2 cannot update Seller1's product -> 403 ACCESS_DENIED
	_, err = productSvc.Update(ctx, seller2, prod.ID, service.ProductInput{
		Name:     "Hijacked",
		Price:    decimal.RequireFromString("1.00"),
		Stock:    1,
		Category: "peripherals",
		Status:   domain.ProductStatusActive,
	})
	assertServiceErr(t, err, http.StatusForbidden, generated.ACCESSDENIED)

	// Seller2 cannot soft-delete Seller1's product -> 403 ACCESS_DENIED
	_, err = productSvc.SoftDelete(ctx, seller2, prod.ID)
	assertServiceErr(t, err, http.StatusForbidden, generated.ACCESSDENIED)

	// Admin CAN update any product
	updated, err := productSvc.Update(ctx, admin, prod.ID, service.ProductInput{
		Name:     "Mechanical Keyboard",
		Price:    decimal.RequireFromString("199.00"),
		Stock:    12,
		Category: "peripherals",
		Status:   domain.ProductStatusActive,
	})
	if err != nil || updated.Name != "Mechanical Keyboard" {
		t.Fatalf("Admin update failed: prod=%+v err=%v", updated, err)
	}

	// Owner SELLER soft-deletes -> ARCHIVED (record still in store)
	archived, err := productSvc.SoftDelete(ctx, seller1, prod.ID)
	if err != nil || archived.Status != domain.ProductStatusArchived {
		t.Fatalf("SoftDelete failed: prod=%+v err=%v", archived, err)
	}
	stillThere, err := productSvc.GetByID(ctx, prod.ID)
	if err != nil || stillThere.Status != domain.ProductStatusArchived {
		t.Fatalf("expected archived product to remain in DB, got %+v err=%v", stillThere, err)
	}
}

func TestPromoCodeServiceValidationAndDuplicate(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	store := newMockStore(func() time.Time { return now })
	promoSvc := service.NewPromoCodeService(&mockPromoRepo{store})
	ctx := context.Background()

	// valid_until <= valid_from -> 400 VALIDATION_ERROR
	_, err := promoSvc.Create(ctx, service.PromoCodeInput{
		Code:           "BAD_DATES",
		DiscountType:   domain.DiscountTypePercentage,
		DiscountValue:  decimal.NewFromInt(10),
		MinOrderAmount: decimal.Zero,
		MaxUses:        5,
		ValidFrom:      now,
		ValidUntil:     now,
		Active:         true,
	})
	assertServiceErr(t, err, http.StatusBadRequest, generated.VALIDATIONERROR)

	// Valid create
	_, err = promoSvc.Create(ctx, service.PromoCodeInput{
		Code:           "SAVE10",
		DiscountType:   domain.DiscountTypePercentage,
		DiscountValue:  decimal.NewFromInt(10),
		MinOrderAmount: decimal.NewFromInt(100),
		MaxUses:        5,
		ValidFrom:      now.Add(-time.Hour),
		ValidUntil:     now.Add(24 * time.Hour),
		Active:         true,
	})
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	// Duplicate code -> 409 PROMO_CODE_ALREADY_EXISTS
	_, err = promoSvc.Create(ctx, service.PromoCodeInput{
		Code:           "SAVE10",
		DiscountType:   domain.DiscountTypePercentage,
		DiscountValue:  decimal.NewFromInt(20),
		MinOrderAmount: decimal.Zero,
		MaxUses:        5,
		ValidFrom:      now.Add(-time.Hour),
		ValidUntil:     now.Add(24 * time.Hour),
		Active:         true,
	})
	assertServiceErr(t, err, http.StatusConflict, generated.PROMOCODEALREADYEXISTS)
}

func TestOrderServiceComplexBusinessLogic(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	store := newMockStore(clock)
	productRepo := &mockProductRepo{store}
	promoRepo := &mockPromoRepo{store}
	orderRepo := &mockOrderRepo{store}
	userOpRepo := &mockUserOpRepo{store}

	orderSvc := service.NewOrderService(store, store, productRepo, orderRepo, promoRepo, userOpRepo, 1*time.Minute).WithClock(clock)

	ctx := context.Background()

	// Seed users
	buyer1 := domain.User{ID: uuid.New(), Email: "b1@example.com", Role: domain.RoleUser}
	buyer2 := domain.User{ID: uuid.New(), Email: "b2@example.com", Role: domain.RoleUser}
	adminUser := domain.User{ID: uuid.New(), Email: "adm@example.com", Role: domain.RoleAdmin}
	seller := domain.User{ID: uuid.New(), Email: "s1@example.com", Role: domain.RoleSeller}
	for _, u := range []domain.User{buyer1, buyer2, adminUser, seller} {
		_ = store.Create(ctx, &u)
	}
	buyer1Claims := auth.Claims{UserID: buyer1.ID, Role: domain.RoleUser}
	buyer2Claims := auth.Claims{UserID: buyer2.ID, Role: domain.RoleUser}
	adminClaims := auth.Claims{UserID: adminUser.ID, Role: domain.RoleAdmin}

	// Seed products
	laptop := domain.Product{ID: uuid.New(), Name: "Laptop", Price: decimal.RequireFromString("1000.00"), Stock: 10, Category: "tech", Status: domain.ProductStatusActive, SellerID: seller.ID}
	mouse := domain.Product{ID: uuid.New(), Name: "Mouse", Price: decimal.RequireFromString("100.00"), Stock: 5, Category: "tech", Status: domain.ProductStatusActive, SellerID: seller.ID}
	inactive := domain.Product{ID: uuid.New(), Name: "Draft", Price: decimal.RequireFromString("50.00"), Stock: 5, Category: "tech", Status: domain.ProductStatusInactive, SellerID: seller.ID}
	for _, p := range []domain.Product{laptop, mouse, inactive} {
		_ = productRepo.Create(ctx, &p)
	}

	// Seed promos
	promo10 := domain.PromoCode{
		ID:             uuid.New(),
		Code:           "SAVE10",
		DiscountType:   domain.DiscountTypePercentage,
		DiscountValue:  decimal.NewFromInt(10),
		MinOrderAmount: decimal.NewFromInt(500),
		MaxUses:        2,
		ValidFrom:      now.Add(-time.Hour),
		ValidUntil:     now.Add(24 * time.Hour),
		Active:         true,
	}
	promoOver70 := domain.PromoCode{
		ID:             uuid.New(),
		Code:           "MEGA80",
		DiscountType:   domain.DiscountTypePercentage,
		DiscountValue:  decimal.NewFromInt(80),
		MinOrderAmount: decimal.Zero,
		MaxUses:        5,
		ValidFrom:      now.Add(-time.Hour),
		ValidUntil:     now.Add(24 * time.Hour),
		Active:         true,
	}
	promoExpired := domain.PromoCode{
		ID:             uuid.New(),
		Code:           "EXPIRED",
		DiscountType:   domain.DiscountTypeFixedAmount,
		DiscountValue:  decimal.NewFromInt(10),
		MinOrderAmount: decimal.Zero,
		MaxUses:        5,
		ValidFrom:      now.Add(-48 * time.Hour),
		ValidUntil:     now.Add(-24 * time.Hour),
		Active:         true,
	}
	for _, pr := range []domain.PromoCode{promo10, promoOver70, promoExpired} {
		_ = promoRepo.Create(ctx, &pr)
	}

	// 1. Inactive product -> 409 PRODUCT_INACTIVE
	_, err := orderSvc.CreateOrder(ctx, buyer1Claims, []domain.OrderItemInput{{ProductID: inactive.ID, Quantity: 1}}, nil)
	assertServiceErr(t, err, http.StatusConflict, generated.PRODUCTINACTIVE)

	// 2. Insufficient stock reports ALL shortages and rolls back
	_, err = orderSvc.CreateOrder(ctx, buyer1Claims, []domain.OrderItemInput{
		{ProductID: laptop.ID, Quantity: 20},
		{ProductID: mouse.ID, Quantity: 9},
	}, nil)
	stockErr := assertServiceErr(t, err, http.StatusConflict, generated.INSUFFICIENTSTOCK)
	if items, ok := stockErr.Details["items"].([]map[string]any); !ok || len(items) != 2 {
		t.Fatalf("expected 2 shortages in details.items, got %#v", stockErr.Details)
	}

	// 3. Promo invalid (expired) -> 422 PROMO_CODE_INVALID and stock NOT deducted!
	expiredCode := "EXPIRED"
	_, err = orderSvc.CreateOrder(ctx, buyer1Claims, []domain.OrderItemInput{{ProductID: laptop.ID, Quantity: 2}}, &expiredCode)
	assertServiceErr(t, err, http.StatusUnprocessableEntity, generated.PROMOCODEINVALID)
	if p, _ := productRepo.GetByID(ctx, laptop.ID); p.Stock != 10 {
		t.Fatalf("expected rollback to preserve stock=10, got %d", p.Stock)
	}

	// 4. Promo min amount -> 422 PROMO_CODE_MIN_AMOUNT and stock NOT deducted!
	save10Code := "SAVE10"
	_, err = orderSvc.CreateOrder(ctx, buyer1Claims, []domain.OrderItemInput{{ProductID: mouse.ID, Quantity: 2}}, &save10Code)
	assertServiceErr(t, err, http.StatusUnprocessableEntity, generated.PROMOCODEMINAMOUNT)
	if p, _ := productRepo.GetByID(ctx, mouse.ID); p.Stock != 5 {
		t.Fatalf("expected rollback to preserve mouse stock=5, got %d", p.Stock)
	}

	// 5. Happy path: Laptop x1 (1000) + SAVE10 (10%) -> discount=100, total=900, stock 10->9, promo uses 0->1
	order1, err := orderSvc.CreateOrder(ctx, buyer1Claims, []domain.OrderItemInput{{ProductID: laptop.ID, Quantity: 1}}, &save10Code)
	if err != nil {
		t.Fatalf("CreateOrder failed: %v", err)
	}
	if !order1.DiscountAmount.Equal(decimal.RequireFromString("100.00")) || !order1.TotalAmount.Equal(decimal.RequireFromString("900.00")) {
		t.Fatalf("unexpected totals: discount=%s total=%s", order1.DiscountAmount, order1.TotalAmount)
	}
	if p, _ := productRepo.GetByID(ctx, laptop.ID); p.Stock != 9 {
		t.Fatalf("expected laptop stock=9, got %d", p.Stock)
	}
	if pr, _ := promoRepo.GetByIDForUpdate(ctx, promo10.ID); pr.CurrentUses != 1 {
		t.Fatalf("expected SAVE10 current_uses=1, got %d", pr.CurrentUses)
	}

	// 6. Immediate second CreateOrder -> 429 ORDER_LIMIT_EXCEEDED
	_, err = orderSvc.CreateOrder(ctx, buyer1Claims, []domain.OrderItemInput{{ProductID: mouse.ID, Quantity: 1}}, nil)
	assertServiceErr(t, err, http.StatusTooManyRequests, generated.ORDERLIMITEXCEEDED)

	// 7. After rate limit expires (+2m), still blocked by active order -> 409 ORDER_HAS_ACTIVE
	now = now.Add(2 * time.Minute)
	_, err = orderSvc.CreateOrder(ctx, buyer1Claims, []domain.OrderItemInput{{ProductID: mouse.ID, Quantity: 1}}, nil)
	assertServiceErr(t, err, http.StatusConflict, generated.ORDERHASACTIVE)

	// 8. Ownership violation for buyer2 on GET / PUT / Cancel -> 403 ORDER_OWNERSHIP_VIOLATION
	_, err = orderSvc.GetOrderByID(ctx, buyer2Claims, order1.ID)
	assertServiceErr(t, err, http.StatusForbidden, generated.ORDEROWNERSHIPVIOLATION)
	_, err = orderSvc.UpdateOrder(ctx, buyer2Claims, order1.ID, []domain.OrderItemInput{{ProductID: mouse.ID, Quantity: 1}})
	assertServiceErr(t, err, http.StatusForbidden, generated.ORDEROWNERSHIPVIOLATION)
	_, err = orderSvc.CancelOrder(ctx, buyer2Claims, order1.ID)
	assertServiceErr(t, err, http.StatusForbidden, generated.ORDEROWNERSHIPVIOLATION)

	// Admin CAN read buyer1's order
	if _, err := orderSvc.GetOrderByID(ctx, adminClaims, order1.ID); err != nil {
		t.Fatalf("Admin GetOrderByID failed: %v", err)
	}

	// 9. UpdateOrder below promo min_order_amount: restores Laptop (9->10), reserves Mouse x2 (5->3),
	// removes promo code (promo_code_id=nil, discount=0, total=200, SAVE10 current_uses 1->0)!
	updated1, err := orderSvc.UpdateOrder(ctx, buyer1Claims, order1.ID, []domain.OrderItemInput{{ProductID: mouse.ID, Quantity: 2}})
	if err != nil {
		t.Fatalf("UpdateOrder failed: %v", err)
	}
	if updated1.PromoCodeID != nil || updated1.PromoCode != nil {
		t.Fatalf("expected promo code removed after subtotal dropped below min_order_amount, got id=%v code=%v", updated1.PromoCodeID, updated1.PromoCode)
	}
	if !updated1.DiscountAmount.Equal(decimal.Zero) || !updated1.TotalAmount.Equal(decimal.RequireFromString("200.00")) {
		t.Fatalf("unexpected updated totals: discount=%s total=%s", updated1.DiscountAmount, updated1.TotalAmount)
	}
	if p, _ := productRepo.GetByID(ctx, laptop.ID); p.Stock != 10 {
		t.Fatalf("expected laptop stock restored to 10, got %d", p.Stock)
	}
	if p, _ := productRepo.GetByID(ctx, mouse.ID); p.Stock != 3 {
		t.Fatalf("expected mouse stock reserved to 3, got %d", p.Stock)
	}
	if pr, _ := promoRepo.GetByIDForUpdate(ctx, promo10.ID); pr.CurrentUses != 0 {
		t.Fatalf("expected SAVE10 current_uses decremented back to 0, got %d", pr.CurrentUses)
	}

	// Immediate second UpdateOrder -> 429 ORDER_LIMIT_EXCEEDED
	_, err = orderSvc.UpdateOrder(ctx, buyer1Claims, order1.ID, []domain.OrderItemInput{{ProductID: mouse.ID, Quantity: 1}})
	assertServiceErr(t, err, http.StatusTooManyRequests, generated.ORDERLIMITEXCEEDED)

	// 10. CancelOrder restores mouse stock (3->5) and sets status=CANCELED
	canceled1, err := orderSvc.CancelOrder(ctx, buyer1Claims, order1.ID)
	if err != nil || canceled1.Status != domain.OrderStatusCanceled {
		t.Fatalf("CancelOrder failed: order=%+v err=%v", canceled1, err)
	}
	if p, _ := productRepo.GetByID(ctx, mouse.ID); p.Stock != 5 {
		t.Fatalf("expected mouse stock restored to 5 after cancel, got %d", p.Stock)
	}

	// Cannot update or re-cancel CANCELED order -> 409 INVALID_STATE_TRANSITION
	_, err = orderSvc.CancelOrder(ctx, buyer1Claims, order1.ID)
	assertServiceErr(t, err, http.StatusConflict, generated.INVALIDSTATETRANSITION)

	// 11. >70% promo code cap rule: MEGA80 (80%) yields discount=0, total=100% of subtotal!
	mega80 := "MEGA80"
	order2, err := orderSvc.CreateOrder(ctx, buyer2Claims, []domain.OrderItemInput{{ProductID: mouse.ID, Quantity: 2}}, &mega80)
	if err != nil {
		t.Fatalf("CreateOrder with MEGA80 failed: %v", err)
	}
	if !order2.DiscountAmount.Equal(decimal.Zero) || !order2.TotalAmount.Equal(decimal.RequireFromString("200.00")) {
		t.Fatalf("expected >70%% promo to give discount=0 total=200, got discount=%s total=%s", order2.DiscountAmount, order2.TotalAmount)
	}

	// 12. Admin state machine transitions: invalid skip rejected, valid chain succeeds
	_, err = orderSvc.TransitionOrderStatus(ctx, order2.ID, domain.OrderStatusPaid)
	assertServiceErr(t, err, http.StatusConflict, generated.INVALIDSTATETRANSITION)

	for _, nextState := range []domain.OrderStatus{
		domain.OrderStatusPaymentPending,
		domain.OrderStatusPaid,
		domain.OrderStatusShipped,
		domain.OrderStatusCompleted,
	} {
		o, err := orderSvc.TransitionOrderStatus(ctx, order2.ID, nextState)
		if err != nil || o.Status != nextState {
			t.Fatalf("TransitionOrderStatus(%s) failed: order=%+v err=%v", nextState, o, err)
		}
	}

	// Cannot cancel COMPLETED order
	_, err = orderSvc.CancelOrder(ctx, buyer2Claims, order2.ID)
	assertServiceErr(t, err, http.StatusConflict, generated.INVALIDSTATETRANSITION)

	// 13. Exhausted promo (max_uses=1), duplicate item aggregation, and admin cancel via TransitionOrderStatus
	promoOnce := domain.PromoCode{
		ID:             uuid.New(),
		Code:           "ONCE1",
		DiscountType:   domain.DiscountTypeFixedAmount,
		DiscountValue:  decimal.NewFromInt(25),
		MinOrderAmount: decimal.Zero,
		MaxUses:        1,
		ValidFrom:      now.Add(-time.Hour),
		ValidUntil:     now.Add(24 * time.Hour),
		Active:         true,
	}
	_ = promoRepo.Create(ctx, &promoOnce)

	now = now.Add(2 * time.Minute)
	onceCode := "ONCE1"
	order3, err := orderSvc.CreateOrder(ctx, buyer1Claims, []domain.OrderItemInput{
		{ProductID: mouse.ID, Quantity: 1},
		{ProductID: mouse.ID, Quantity: 1}, // duplicate product_id aggregated -> qty 2
	}, &onceCode)
	if err != nil {
		t.Fatalf("CreateOrder duplicate aggregation failed: %v", err)
	}
	if len(order3.Items) != 1 || order3.Items[0].Quantity != 2 {
		t.Fatalf("expected aggregated single item with quantity=2, got %+v", order3.Items)
	}
	if !order3.DiscountAmount.Equal(decimal.RequireFromString("25.00")) || !order3.TotalAmount.Equal(decimal.RequireFromString("175.00")) {
		t.Fatalf("expected discount=25 total=175, got discount=%s total=%s", order3.DiscountAmount, order3.TotalAmount)
	}

	// Second user trying exhausted ONCE1 -> 422 PROMO_CODE_INVALID + stock untouched
	mouseBefore, _ := productRepo.GetByID(ctx, mouse.ID)
	_, err = orderSvc.CreateOrder(ctx, buyer2Claims, []domain.OrderItemInput{{ProductID: mouse.ID, Quantity: 1}}, &onceCode)
	assertServiceErr(t, err, http.StatusUnprocessableEntity, generated.PROMOCODEINVALID)
	if mouseAfter, _ := productRepo.GetByID(ctx, mouse.ID); mouseAfter.Stock != mouseBefore.Stock {
		t.Fatalf("expected stock unchanged on exhausted promo rollback: before=%d after=%d", mouseBefore.Stock, mouseAfter.Stock)
	}

	// Admin transitions order3 CREATED -> PAYMENT_PENDING -> CANCELED and restores stock + promo uses!
	if _, err := orderSvc.TransitionOrderStatus(ctx, order3.ID, domain.OrderStatusPaymentPending); err != nil {
		t.Fatalf("transition to PAYMENT_PENDING failed: %v", err)
	}
	if _, err := orderSvc.TransitionOrderStatus(ctx, order3.ID, domain.OrderStatusCanceled); err != nil {
		t.Fatalf("admin cancel via TransitionOrderStatus failed: %v", err)
	}
	if mouseFinal, _ := productRepo.GetByID(ctx, mouse.ID); mouseFinal.Stock != mouseBefore.Stock+2 {
		t.Fatalf("expected mouse stock restored by 2 on admin cancel, got %d (was %d)", mouseFinal.Stock, mouseBefore.Stock)
	}
	if prFinal, _ := promoRepo.GetByIDForUpdate(ctx, promoOnce.ID); prFinal.CurrentUses != 0 {
		t.Fatalf("expected ONCE1 current_uses decremented back to 0, got %d", prFinal.CurrentUses)
	}
}
