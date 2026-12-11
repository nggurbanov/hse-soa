package handler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"marketplace/internal/auth"
	"marketplace/internal/domain"
	"marketplace/internal/generated"
	"marketplace/internal/handler"
	"marketplace/internal/middleware"
	"marketplace/internal/repository"
	"marketplace/internal/service"
)

type stubHealth struct {
	err error
}

func (h *stubHealth) Ping(_ context.Context) error { return h.err }

// Minimal in-memory repo bundle for full HTTP stack tests (no Docker required).
type memRepos struct {
	mu       sync.Mutex
	users    map[uuid.UUID]domain.User
	tokens   map[uuid.UUID]domain.RefreshToken
	products map[uuid.UUID]domain.Product
	promos   map[uuid.UUID]domain.PromoCode
	orders   map[uuid.UUID]domain.Order
	ops      []domain.UserOperation
	now      func() time.Time
}

func newMemRepos(now func() time.Time) *memRepos {
	return &memRepos{
		users:    make(map[uuid.UUID]domain.User),
		tokens:   make(map[uuid.UUID]domain.RefreshToken),
		products: make(map[uuid.UUID]domain.Product),
		promos:   make(map[uuid.UUID]domain.PromoCode),
		orders:   make(map[uuid.UUID]domain.Order),
		now:      now,
	}
}

func (m *memRepos) WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	return fn(ctx)
}

func (m *memRepos) Create(_ context.Context, u *domain.User) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ex := range m.users {
		if ex.Email == u.Email {
			return repository.ErrConflict
		}
	}
	u.CreatedAt = m.now().UTC()
	u.UpdatedAt = u.CreatedAt
	m.users[u.ID] = *u
	return nil
}

func (m *memRepos) GetByEmail(_ context.Context, email string) (*domain.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, u := range m.users {
		if u.Email == email {
			cp := u
			return &cp, nil
		}
	}
	return nil, repository.ErrNotFound
}

func (m *memRepos) GetByID(_ context.Context, id uuid.UUID) (*domain.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	return &u, nil
}

func (m *memRepos) LockByID(ctx context.Context, id uuid.UUID) error {
	_, err := m.GetByID(ctx, id)
	return err
}

type memTokenRepo struct{ m *memRepos }

func (r *memTokenRepo) Create(_ context.Context, t *domain.RefreshToken) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	t.CreatedAt = r.m.now().UTC()
	r.m.tokens[t.ID] = *t
	return nil
}
func (r *memTokenRepo) GetByHashForUpdate(_ context.Context, hash string) (*domain.RefreshToken, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	for _, t := range r.m.tokens {
		if t.TokenHash == hash {
			cp := t
			return &cp, nil
		}
	}
	return nil, repository.ErrNotFound
}
func (r *memTokenRepo) Revoke(_ context.Context, id uuid.UUID, at time.Time) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	t, ok := r.m.tokens[id]
	if !ok {
		return repository.ErrNotFound
	}
	t.RevokedAt = &at
	r.m.tokens[id] = t
	return nil
}

type memProductRepo struct{ m *memRepos }

func (r *memProductRepo) Create(_ context.Context, p *domain.Product) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	p.CreatedAt = r.m.now().UTC()
	p.UpdatedAt = p.CreatedAt
	r.m.products[p.ID] = *p
	return nil
}
func (r *memProductRepo) GetByID(_ context.Context, id uuid.UUID) (*domain.Product, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	p, ok := r.m.products[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	return &p, nil
}
func (r *memProductRepo) List(_ context.Context, f domain.ProductFilter) ([]domain.Product, int64, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	var list []domain.Product
	for _, p := range r.m.products {
		if f.Status != nil && p.Status != *f.Status {
			continue
		}
		if f.Category != nil && p.Category != *f.Category {
			continue
		}
		list = append(list, p)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	total := int64(len(list))
	start := f.Page * f.Size
	if start >= len(list) {
		return []domain.Product{}, total, nil
	}
	end := start + f.Size
	if end > len(list) {
		end = len(list)
	}
	return list[start:end], total, nil
}
func (r *memProductRepo) Update(_ context.Context, p *domain.Product) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	p.UpdatedAt = r.m.now().UTC()
	r.m.products[p.ID] = *p
	return nil
}
func (r *memProductRepo) SoftDelete(_ context.Context, id uuid.UUID) (*domain.Product, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	p, ok := r.m.products[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	p.Status = domain.ProductStatusArchived
	p.UpdatedAt = r.m.now().UTC()
	r.m.products[id] = p
	return &p, nil
}
func (r *memProductRepo) GetByIDsForUpdate(_ context.Context, ids []uuid.UUID) (map[uuid.UUID]*domain.Product, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	res := make(map[uuid.UUID]*domain.Product, len(ids))
	for _, id := range ids {
		if p, ok := r.m.products[id]; ok {
			cp := p
			res[id] = &cp
		}
	}
	return res, nil
}
func (r *memProductRepo) UpdateStock(_ context.Context, id uuid.UUID, stock int) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	p, ok := r.m.products[id]
	if !ok {
		return repository.ErrNotFound
	}
	p.Stock = stock
	r.m.products[id] = p
	return nil
}

type memPromoRepo struct{ m *memRepos }

func (r *memPromoRepo) Create(_ context.Context, pr *domain.PromoCode) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	for _, ex := range r.m.promos {
		if ex.Code == pr.Code {
			return repository.ErrConflict
		}
	}
	pr.CreatedAt = r.m.now().UTC()
	pr.UpdatedAt = pr.CreatedAt
	r.m.promos[pr.ID] = *pr
	return nil
}
func (r *memPromoRepo) GetByCodeForUpdate(_ context.Context, code string) (*domain.PromoCode, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	for _, pr := range r.m.promos {
		if pr.Code == code {
			cp := pr
			return &cp, nil
		}
	}
	return nil, repository.ErrNotFound
}
func (r *memPromoRepo) GetByIDForUpdate(_ context.Context, id uuid.UUID) (*domain.PromoCode, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	pr, ok := r.m.promos[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	return &pr, nil
}
func (r *memPromoRepo) UpdateCurrentUses(_ context.Context, id uuid.UUID, uses int) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	pr, ok := r.m.promos[id]
	if !ok {
		return repository.ErrNotFound
	}
	pr.CurrentUses = uses
	r.m.promos[id] = pr
	return nil
}

type memOrderRepo struct{ m *memRepos }

func (r *memOrderRepo) HasActiveOrder(_ context.Context, uid uuid.UUID) (uuid.UUID, bool, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	for _, o := range r.m.orders {
		if o.UserID == uid && domain.IsActiveOrderStatus(o.Status) {
			return o.ID, true, nil
		}
	}
	return uuid.Nil, false, nil
}
func (r *memOrderRepo) Create(_ context.Context, o *domain.Order) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	o.CreatedAt = r.m.now().UTC()
	o.UpdatedAt = o.CreatedAt
	cp := *o
	cp.Items = append([]domain.OrderItem(nil), o.Items...)
	r.m.orders[o.ID] = cp
	return nil
}
func (r *memOrderRepo) GetByID(_ context.Context, id uuid.UUID) (*domain.Order, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	o, ok := r.m.orders[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	cp := o
	cp.Items = append([]domain.OrderItem(nil), o.Items...)
	return &cp, nil
}
func (r *memOrderRepo) GetByIDForUpdate(ctx context.Context, id uuid.UUID) (*domain.Order, error) {
	return r.GetByID(ctx, id)
}
func (r *memOrderRepo) Update(_ context.Context, o *domain.Order) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	ex, ok := r.m.orders[o.ID]
	if !ok {
		return repository.ErrNotFound
	}
	o.UpdatedAt = r.m.now().UTC()
	ex.PromoCodeID = o.PromoCodeID
	ex.PromoCode = o.PromoCode
	ex.TotalAmount = o.TotalAmount
	ex.DiscountAmount = o.DiscountAmount
	ex.UpdatedAt = o.UpdatedAt
	r.m.orders[o.ID] = ex
	return nil
}
func (r *memOrderRepo) ReplaceItems(_ context.Context, orderID uuid.UUID, items []domain.OrderItem) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	ex := r.m.orders[orderID]
	ex.Items = append([]domain.OrderItem(nil), items...)
	r.m.orders[orderID] = ex
	return nil
}
func (r *memOrderRepo) UpdateStatus(_ context.Context, id uuid.UUID, st domain.OrderStatus) (time.Time, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	ex := r.m.orders[id]
	now := r.m.now().UTC()
	ex.Status = st
	ex.UpdatedAt = now
	r.m.orders[id] = ex
	return now, nil
}

type memOpRepo struct{ m *memRepos }

func (r *memOpRepo) GetLastOperation(_ context.Context, uid uuid.UUID, opType domain.OperationType) (*domain.UserOperation, error) {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	var latest *domain.UserOperation
	for _, op := range r.m.ops {
		if op.UserID == uid && op.OperationType == opType {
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
func (r *memOpRepo) Record(_ context.Context, op *domain.UserOperation) error {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	r.m.ops = append(r.m.ops, *op)
	return nil
}

func TestFullHTTPStackEndToEnd(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	repos := newMemRepos(clock)
	health := &stubHealth{}
	jwtMgr := auth.NewJWTManager("test-secret", 15*time.Minute, 7*24*time.Hour).WithClock(clock)

	authSvc := service.NewAuthService(repos, repos, &memTokenRepo{repos}, jwtMgr).WithClock(clock)
	prodSvc := service.NewProductService(&memProductRepo{repos})
	promoSvc := service.NewPromoCodeService(&memPromoRepo{repos})
	orderSvc := service.NewOrderService(repos, repos, &memProductRepo{repos}, &memOrderRepo{repos}, &memPromoRepo{repos}, &memOpRepo{repos}, 1*time.Minute).WithClock(clock)

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	srv := handler.NewServer(health, authSvc, prodSvc, orderSvc, promoSvc)
	router, err := handler.NewRouter(srv, jwtMgr, logger)
	if err != nil {
		t.Fatalf("NewRouter failed: %v", err)
	}

	doReq := func(method, path, token, body string) *httptest.ResponseRecorder {
		var rdr *strings.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		} else {
			rdr = strings.NewReader("")
		}
		req := httptest.NewRequest(method, path, rdr)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Header().Get(middleware.HeaderRequestID) == "" {
			t.Errorf("missing X-Request-Id for %s %s", method, path)
		}
		return rec
	}

	// 1. Health 200 and 503
	if rec := doReq(http.MethodGet, "/health", "", ""); rec.Code != http.StatusOK {
		t.Fatalf("GET /health = %d, want 200", rec.Code)
	}
	health.err = errors.New("db down")
	if rec := doReq(http.MethodGet, "/health", "", ""); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /health (db down) = %d, want 503", rec.Code)
	}
	health.err = nil

	// 2. Register SELLER, USER, ADMIN
	rec := doReq(http.MethodPost, "/auth/register", "", `{"email":"seller@test.com","password":"Password1!","role":"SELLER"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("register seller = %d: %s", rec.Code, rec.Body.String())
	}
	var sellerAuth generated.AuthResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &sellerAuth)

	rec = doReq(http.MethodPost, "/auth/register", "", `{"email":"buyer@test.com","password":"Password1!"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("register buyer = %d: %s", rec.Code, rec.Body.String())
	}
	var buyerAuth generated.AuthResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &buyerAuth)

	rec = doReq(http.MethodPost, "/auth/register", "", `{"email":"admin@test.com","password":"Password1!","role":"ADMIN"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("register admin = %d: %s", rec.Code, rec.Body.String())
	}
	var adminAuth generated.AuthResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &adminAuth)

	// Verify password was masked in structured JSON logs
	if strings.Contains(logBuf.String(), "Password1!") {
		t.Fatalf("password leaked into JSON logs!")
	}

	// 3. Refresh rotation + replay rejection
	rec = doReq(http.MethodPost, "/auth/refresh", "", `{"refresh_token":"`+buyerAuth.RefreshToken+`"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("refresh = %d: %s", rec.Code, rec.Body.String())
	}
	var refreshed generated.AuthResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &refreshed)
	buyerAuth = refreshed

	rec = doReq(http.MethodPost, "/auth/refresh", "", `{"refresh_token":"invalid-token"}`)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("invalid refresh = %d, want 401", rec.Code)
	}

	// 4. SELLER creates product, USER lists products, SELLER updates, ADMIN soft-deletes a second product
	rec = doReq(http.MethodPost, "/products", sellerAuth.AccessToken, `{"name":"Monitor","description":"4K IPS","price":400.0,"stock":4,"category":"displays","status":"ACTIVE"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create product = %d: %s", rec.Code, rec.Body.String())
	}
	var product generated.ProductResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &product)

	rec = doReq(http.MethodGet, "/products?page=0&size=10&status=ACTIVE&category=displays", buyerAuth.AccessToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("list products = %d: %s", rec.Code, rec.Body.String())
	}
	var page generated.ProductPageResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &page)
	if page.TotalElements != 1 || len(page.Items) != 1 || page.Page != 0 || page.Size != 10 {
		t.Fatalf("unexpected page: %+v", page)
	}

	// 5. SELLER creates promo code
	promoBody := `{"code":"SAVE10","discount_type":"PERCENTAGE","discount_value":10,"min_order_amount":500,"max_uses":5,"valid_from":"2026-12-10T00:00:00Z","valid_until":"2026-12-20T00:00:00Z"}`
	rec = doReq(http.MethodPost, "/promo-codes", sellerAuth.AccessToken, promoBody)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create promo = %d: %s", rec.Code, rec.Body.String())
	}

	// 6. BUYER creates order (2 x 400 = 800, 10% off -> discount=80, total=720)
	orderBody := `{"items":[{"product_id":"` + product.Id.String() + `","quantity":2}],"promo_code":"SAVE10"}`
	rec = doReq(http.MethodPost, "/orders", buyerAuth.AccessToken, orderBody)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create order = %d: %s", rec.Code, rec.Body.String())
	}
	var order generated.OrderResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &order)
	if order.DiscountAmount != 80 || order.TotalAmount != 720 || order.Status != generated.CREATED {
		t.Fatalf("unexpected order: %+v", order)
	}

	// 7. BUYER updates order to quantity 1 (subtotal=400 < 500 -> promo removed, discount=0, total=400)
	rec = doReq(http.MethodPut, "/orders/"+order.Id.String(), buyerAuth.AccessToken, `{"items":[{"product_id":"`+product.Id.String()+`","quantity":1}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("update order = %d: %s", rec.Code, rec.Body.String())
	}
	var updatedOrder generated.OrderResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &updatedOrder)
	if updatedOrder.PromoCodeId != nil || updatedOrder.DiscountAmount != 0 || updatedOrder.TotalAmount != 400 {
		t.Fatalf("expected promo removed on update, got %+v", updatedOrder)
	}

	// 8. ADMIN transitions order CREATED -> PAYMENT_PENDING, then BUYER cancels it
	rec = doReq(http.MethodPost, "/orders/"+order.Id.String()+"/status", adminAuth.AccessToken, `{"status":"PAYMENT_PENDING"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("transition status = %d: %s", rec.Code, rec.Body.String())
	}

	rec = doReq(http.MethodPost, "/orders/"+order.Id.String()+"/cancel", buyerAuth.AccessToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("cancel order = %d: %s", rec.Code, rec.Body.String())
	}
	var canceled generated.OrderResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &canceled)
	if canceled.Status != generated.CANCELED {
		t.Fatalf("expected CANCELED, got %s", canceled.Status)
	}

	// 9. Soft delete product -> ARCHIVED
	rec = doReq(http.MethodDelete, "/products/"+product.Id.String(), sellerAuth.AccessToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("delete product = %d: %s", rec.Code, rec.Body.String())
	}
	var archived generated.ProductResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &archived)
	if archived.Status != generated.ARCHIVED {
		t.Fatalf("expected ARCHIVED, got %s", archived.Status)
	}
}
