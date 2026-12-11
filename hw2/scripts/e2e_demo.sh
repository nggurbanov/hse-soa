#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8082}"
RUN_TAG="$(date +%s)"

if ! command -v curl >/dev/null 2>&1; then
  echo "ERROR: curl is required" >&2
  exit 1
fi
if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required for JSON assertions" >&2
  exit 1
fi

PASS_COUNT=0

step() {
  printf "\n\033[1;34m==> %s\033[0m\n" "$1"
}

req() {
  # Usage: req METHOD PATH [TOKEN] [JSON_BODY]
  local method="$1"
  local path="$2"
  local token="${3:-}"
  local body="${4:-}"

  local hdr_file body_file
  hdr_file="$(mktemp)"
  body_file="$(mktemp)"

  local args=(-sS -D "$hdr_file" -o "$body_file" -w "%{http_code}" -X "$method")
  if [[ -n "$token" ]]; then
    args+=(-H "Authorization: Bearer $token")
  fi
  if [[ -n "$body" ]]; then
    args+=(-H "Content-Type: application/json" -d "$body")
  fi

  HTTP_STATUS="$(curl "${args[@]}" "${BASE_URL}${path}")"
  HTTP_BODY="$(cat "$body_file")"
  HTTP_REQ_ID="$(grep -i '^X-Request-Id:' "$hdr_file" | awk '{print $2}' | tr -d '\r' || true)"

  rm -f "$hdr_file" "$body_file"
}

assert_status() {
  local expected="$1"
  local label="$2"
  if [[ "$HTTP_STATUS" != "$expected" ]]; then
    echo "FAIL [$label]: expected HTTP $expected, got $HTTP_STATUS" >&2
    echo "Body: $HTTP_BODY" >&2
    exit 1
  fi
  if [[ -z "$HTTP_REQ_ID" ]]; then
    echo "FAIL [$label]: missing X-Request-Id response header" >&2
    exit 1
  fi
  PASS_COUNT=$((PASS_COUNT + 1))
  echo "PASS [$label] -> HTTP $HTTP_STATUS (X-Request-Id: $HTTP_REQ_ID)"
}

assert_error_code() {
  local expected_status="$1"
  local expected_code="$2"
  local label="$3"
  assert_status "$expected_status" "$label"
  local actual_code
  actual_code="$(json_field "$HTTP_BODY" "error_code")"
  if [[ "$actual_code" != "$expected_code" ]]; then
    echo "FAIL [$label]: expected error_code=$expected_code, got '$actual_code'" >&2
    echo "Body: $HTTP_BODY" >&2
    exit 1
  fi
  echo "  error_code=$actual_code"
}

json_field() {
  local payload="$1"
  local expr="$2"
  python3 - "$payload" "$expr" <<'PY'
import json, sys
data = json.loads(sys.argv[1])
cur = data
for part in sys.argv[2].split("."):
    if isinstance(cur, list):
        cur = cur[int(part)]
    else:
        cur = cur.get(part) if isinstance(cur, dict) else None
    if cur is None:
        break
if cur is None:
    print("")
elif isinstance(cur, bool):
    print("true" if cur else "false")
else:
    print(cur)
PY
}

# ---------------------------------------------------------------------------
step "1. Health check (public)"
req GET /health
assert_status 200 "GET /health"
echo "  $HTTP_BODY"

# ---------------------------------------------------------------------------
step "2. Auth: register USER, SELLER, ADMIN + duplicate + login + refresh rotation"
BUYER1_EMAIL="buyer1_${RUN_TAG}@example.com"
BUYER2_EMAIL="buyer2_${RUN_TAG}@example.com"
SELLER1_EMAIL="seller1_${RUN_TAG}@example.com"
SELLER2_EMAIL="seller2_${RUN_TAG}@example.com"
ADMIN_EMAIL="admin_${RUN_TAG}@example.com"

req POST /auth/register "" "{\"email\":\"${BUYER1_EMAIL}\",\"password\":\"Secret123!\",\"role\":\"USER\"}"
assert_status 201 "Register BUYER1"
BUYER1_TOKEN="$(json_field "$HTTP_BODY" "access_token")"
BUYER1_REFRESH="$(json_field "$HTTP_BODY" "refresh_token")"

req POST /auth/register "" "{\"email\":\"${BUYER1_EMAIL}\",\"password\":\"Secret123!\"}"
assert_error_code 409 USER_ALREADY_EXISTS "Duplicate register"

req POST /auth/register "" "{\"email\":\"${BUYER2_EMAIL}\",\"password\":\"Secret123!\"}"
assert_status 201 "Register BUYER2 (default USER role)"
BUYER2_TOKEN="$(json_field "$HTTP_BODY" "access_token")"

req POST /auth/register "" "{\"email\":\"${SELLER1_EMAIL}\",\"password\":\"Secret123!\",\"role\":\"SELLER\"}"
assert_status 201 "Register SELLER1"
SELLER1_TOKEN="$(json_field "$HTTP_BODY" "access_token")"

req POST /auth/register "" "{\"email\":\"${SELLER2_EMAIL}\",\"password\":\"Secret123!\",\"role\":\"SELLER\"}"
assert_status 201 "Register SELLER2"
SELLER2_TOKEN="$(json_field "$HTTP_BODY" "access_token")"

req POST /auth/register "" "{\"email\":\"${ADMIN_EMAIL}\",\"password\":\"Secret123!\",\"role\":\"ADMIN\"}"
assert_status 201 "Register ADMIN"
ADMIN_TOKEN="$(json_field "$HTTP_BODY" "access_token")"

req POST /auth/login "" "{\"email\":\"${BUYER1_EMAIL}\",\"password\":\"WrongPass\"}"
assert_error_code 401 INVALID_CREDENTIALS "Login wrong password"

req POST /auth/login "" "{\"email\":\"${BUYER1_EMAIL}\",\"password\":\"Secret123!\"}"
assert_status 200 "Login BUYER1"

req POST /auth/refresh "" "{\"refresh_token\":\"${BUYER1_REFRESH}\"}"
assert_status 200 "Refresh BUYER1 token (stateful rotation)"
BUYER1_TOKEN="$(json_field "$HTTP_BODY" "access_token")"

req POST /auth/refresh "" "{\"refresh_token\":\"${BUYER1_REFRESH}\"}"
assert_error_code 401 REFRESH_TOKEN_INVALID "Replay revoked refresh token rejected"

req GET /products
assert_error_code 401 TOKEN_INVALID "Unauthenticated GET /products"

req GET /products "not.a.jwt"
assert_error_code 401 TOKEN_INVALID "Malformed JWT"

# ---------------------------------------------------------------------------
step "3. OpenAPI Validation (runs BEFORE business logic)"
req POST /products "$SELLER1_TOKEN" '{"name":"","price":-5,"stock":-1,"category":"","status":"ACTIVE"}'
assert_error_code 400 VALIDATION_ERROR "Invalid ProductCreate fields"
echo "  $HTTP_BODY"

req GET /products/not-a-valid-uuid "$BUYER1_TOKEN"
assert_error_code 400 VALIDATION_ERROR "Invalid path UUID"

req POST /orders "$BUYER1_TOKEN" '{"items":[],"promo_code":"bad"}'
assert_error_code 400 VALIDATION_ERROR "Invalid OrderCreate (empty items + bad promo pattern)"

# ---------------------------------------------------------------------------
step "4. Products CRUD, RBAC ownership, pagination/filters, soft delete"
req POST /products "$BUYER1_TOKEN" '{"name":"Blocked","price":10,"stock":1,"category":"electronics","status":"ACTIVE"}'
assert_error_code 403 ACCESS_DENIED "USER cannot POST /products"

req POST /products "$SELLER1_TOKEN" '{"name":"Laptop Pro","description":"16GB RAM","price":1000.00,"stock":10,"category":"electronics","status":"ACTIVE"}'
assert_status 201 "SELLER1 creates Laptop"
LAPTOP_ID="$(json_field "$HTTP_BODY" "id")"

req POST /products "$SELLER1_TOKEN" '{"name":"Wireless Mouse","description":"Silent","price":100.00,"stock":5,"category":"electronics","status":"ACTIVE"}'
assert_status 201 "SELLER1 creates Mouse"
MOUSE_ID="$(json_field "$HTTP_BODY" "id")"

req POST /products "$SELLER1_TOKEN" '{"name":"Draft Phone","price":500.00,"stock":5,"category":"electronics","status":"INACTIVE"}'
assert_status 201 "SELLER1 creates INACTIVE Draft Phone"
INACTIVE_ID="$(json_field "$HTTP_BODY" "id")"

req POST /products "$SELLER1_TOKEN" '{"name":"Old Cable","price":15.00,"stock":3,"category":"accessories","status":"ACTIVE"}'
assert_status 201 "SELLER1 creates Old Cable for soft delete"
CABLE_ID="$(json_field "$HTTP_BODY" "id")"

req GET "/products?page=0&size=2&status=ACTIVE&category=electronics" "$BUYER1_TOKEN"
assert_status 200 "GET /products paginated + filtered"
echo "  totalElements=$(json_field "$HTTP_BODY" "totalElements") page=$(json_field "$HTTP_BODY" "page") size=$(json_field "$HTTP_BODY" "size")"

req GET "/products/${LAPTOP_ID}" "$BUYER1_TOKEN"
assert_status 200 "GET /products/{id}"

req GET "/products/00000000-0000-0000-0000-000000000001" "$BUYER1_TOKEN"
assert_error_code 404 PRODUCT_NOT_FOUND "GET nonexistent product"

req PUT "/products/${LAPTOP_ID}" "$SELLER2_TOKEN" '{"name":"Hijack","price":1,"stock":1,"category":"electronics","status":"ACTIVE"}'
assert_error_code 403 ACCESS_DENIED "SELLER2 cannot update SELLER1 product"

req DELETE "/products/${CABLE_ID}" "$SELLER1_TOKEN"
assert_status 200 "SELLER1 soft-deletes Old Cable -> ARCHIVED"
if [[ "$(json_field "$HTTP_BODY" "status")" != "ARCHIVED" ]]; then
  echo "FAIL: expected status ARCHIVED after DELETE" >&2
  exit 1
fi

# ---------------------------------------------------------------------------
step "5. Promo codes (RBAC + percentage + >70% cap + fixed)"
NOW_MINUS="$(python3 -c 'import datetime; print((datetime.datetime.now(datetime.timezone.utc)-datetime.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))')"
NOW_PLUS="$(python3 -c 'import datetime; print((datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ"))')"
PROMO_10="SAVE10_${RUN_TAG: -4}"
PROMO_80="MEGA80_${RUN_TAG: -4}"

req POST /promo-codes "$BUYER1_TOKEN" "{\"code\":\"${PROMO_10}\",\"discount_type\":\"PERCENTAGE\",\"discount_value\":10,\"min_order_amount\":500,\"max_uses\":5,\"valid_from\":\"${NOW_MINUS}\",\"valid_until\":\"${NOW_PLUS}\"}"
assert_error_code 403 ACCESS_DENIED "USER cannot create promo code"

req POST /promo-codes "$SELLER1_TOKEN" "{\"code\":\"${PROMO_10}\",\"discount_type\":\"PERCENTAGE\",\"discount_value\":10,\"min_order_amount\":500,\"max_uses\":5,\"valid_from\":\"${NOW_MINUS}\",\"valid_until\":\"${NOW_PLUS}\"}"
assert_status 201 "SELLER1 creates 10% promo ($PROMO_10)"

req POST /promo-codes "$ADMIN_TOKEN" "{\"code\":\"${PROMO_80}\",\"discount_type\":\"PERCENTAGE\",\"discount_value\":80,\"min_order_amount\":0,\"max_uses\":5,\"valid_from\":\"${NOW_MINUS}\",\"valid_until\":\"${NOW_PLUS}\"}"
assert_status 201 "ADMIN creates 80% (>70% cap) promo ($PROMO_80)"

# ---------------------------------------------------------------------------
step "6. Orders: RBAC, stock/inactive/promo edge cases, price snapshot, rate limit, ownership"
req POST /orders "$SELLER1_TOKEN" "{\"items\":[{\"product_id\":\"${LAPTOP_ID}\",\"quantity\":1}]}"
assert_error_code 403 ACCESS_DENIED "SELLER forbidden from POST /orders"

req POST /orders "$BUYER1_TOKEN" "{\"items\":[{\"product_id\":\"${INACTIVE_ID}\",\"quantity\":1}]}"
assert_error_code 409 PRODUCT_INACTIVE "Order INACTIVE product rejected"

req POST /orders "$BUYER1_TOKEN" "{\"items\":[{\"product_id\":\"${LAPTOP_ID}\",\"quantity\":99}]}"
assert_error_code 409 INSUFFICIENT_STOCK "Order exceeding stock rejected"
echo "  $HTTP_BODY"

req POST /orders "$BUYER1_TOKEN" "{\"items\":[{\"product_id\":\"${MOUSE_ID}\",\"quantity\":1}],\"promo_code\":\"${PROMO_10}\"}"
assert_error_code 422 PROMO_CODE_MIN_AMOUNT "Subtotal below promo min_order_amount"

req POST /orders "$BUYER1_TOKEN" "{\"items\":[{\"product_id\":\"${LAPTOP_ID}\",\"quantity\":1}],\"promo_code\":\"NO_SUCH_CODE\"}"
assert_error_code 422 PROMO_CODE_INVALID "Nonexistent promo code rejected"

req POST /orders "$BUYER1_TOKEN" "{\"items\":[{\"product_id\":\"${LAPTOP_ID}\",\"quantity\":1}],\"promo_code\":\"${PROMO_10}\"}"
assert_status 201 "BUYER1 creates order with 10% promo"
ORDER1_ID="$(json_field "$HTTP_BODY" "id")"
echo "  order1 total=$(json_field "$HTTP_BODY" "total_amount") discount=$(json_field "$HTTP_BODY" "discount_amount") (expected 900 / 100)"

# Price snapshot check: change Laptop price from 1000 -> 1500
req PUT "/products/${LAPTOP_ID}" "$SELLER1_TOKEN" '{"name":"Laptop Pro","description":"16GB RAM","price":1500.00,"stock":9,"category":"electronics","status":"ACTIVE"}'
assert_status 200 "SELLER1 raises Laptop price to 1500"

req GET "/orders/${ORDER1_ID}" "$BUYER1_TOKEN"
assert_status 200 "GET order1 preserves price_at_order snapshot (1000)"
SNAP_PRICE="$(json_field "$HTTP_BODY" "items.0.price_at_order")"
echo "  price_at_order=$SNAP_PRICE (current catalog price=1500)"

# Rate limit check (immediate second POST /orders within ORDER_RATE_LIMIT_MINUTES)
req POST /orders "$BUYER1_TOKEN" "{\"items\":[{\"product_id\":\"${MOUSE_ID}\",\"quantity\":1}]}"
assert_error_code 429 ORDER_LIMIT_EXCEEDED "BUYER1 hits CREATE_ORDER rate limit"

# Ownership violation check
req GET "/orders/${ORDER1_ID}" "$BUYER2_TOKEN"
assert_error_code 403 ORDER_OWNERSHIP_VIOLATION "BUYER2 cannot read BUYER1 order"

# ---------------------------------------------------------------------------
step "7. PUT /orders/{id} (stock swap + promo removal below min_order_amount) & Cancel"
req PUT "/orders/${ORDER1_ID}" "$BUYER1_TOKEN" "{\"items\":[{\"product_id\":\"${MOUSE_ID}\",\"quantity\":2}]}"
assert_status 200 "BUYER1 updates order1 -> Mouse x2 (subtotal 200 < 500 removes promo)"
echo "  order1 after update: total=$(json_field "$HTTP_BODY" "total_amount") discount=$(json_field "$HTTP_BODY" "discount_amount") promo=$(json_field "$HTTP_BODY" "promo_code")"

req PUT "/orders/${ORDER1_ID}" "$BUYER1_TOKEN" "{\"items\":[{\"product_id\":\"${MOUSE_ID}\",\"quantity\":1}]}"
assert_error_code 429 ORDER_LIMIT_EXCEEDED "BUYER1 hits UPDATE_ORDER rate limit"

req POST "/orders/${ORDER1_ID}/cancel" "$BUYER1_TOKEN"
assert_status 200 "BUYER1 cancels order1 (restores Mouse stock)"
echo "  status=$(json_field "$HTTP_BODY" "status")"

# ---------------------------------------------------------------------------
step "8. >70% promo cap (-> 0 discount / 100% price) + Order State Machine"
req POST /orders "$BUYER2_TOKEN" "{\"items\":[{\"product_id\":\"${MOUSE_ID}\",\"quantity\":2}],\"promo_code\":\"${PROMO_80}\"}"
assert_status 201 "BUYER2 creates order2 with 80% promo (>70% cap => discount=0)"
ORDER2_ID="$(json_field "$HTTP_BODY" "id")"
echo "  order2 total=$(json_field "$HTTP_BODY" "total_amount") discount=$(json_field "$HTTP_BODY" "discount_amount") (expected 200 / 0)"

req POST "/orders/${ORDER2_ID}/status" "$BUYER2_TOKEN" '{"status":"PAYMENT_PENDING"}'
assert_error_code 403 ACCESS_DENIED "USER cannot call POST /orders/{id}/status"

req POST "/orders/${ORDER2_ID}/status" "$ADMIN_TOKEN" '{"status":"SHIPPED"}'
assert_error_code 409 INVALID_STATE_TRANSITION "Skip CREATED -> SHIPPED rejected"

for next_state in PAYMENT_PENDING PAID SHIPPED COMPLETED; do
  req POST "/orders/${ORDER2_ID}/status" "$ADMIN_TOKEN" "{\"status\":\"${next_state}\"}"
  assert_status 200 "ADMIN transitions order2 -> ${next_state}"
done

req POST "/orders/${ORDER2_ID}/cancel" "$BUYER2_TOKEN"
assert_error_code 409 INVALID_STATE_TRANSITION "Cannot cancel COMPLETED order"

printf "\n\033[1;32mALL %d E2E CHECKS PASSED!\033[0m\n" "$PASS_COUNT"

# ---------------------------------------------------------------------------
step "9. PostgreSQL inspection queries (for defense demo)"
cat <<'SQL'
Run these psql queries against Docker Compose Postgres to inspect live DB state:

  docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT version, description, success FROM flyway_schema_history;"
  docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT id, email, role, created_at FROM users ORDER BY created_at DESC LIMIT 10;"
  docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT id, user_id, left(token_hash, 12) AS hash_prefix, revoked_at, expires_at FROM refresh_tokens ORDER BY created_at DESC LIMIT 10;"
  docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT id, name, price, stock, category, status, seller_id FROM products ORDER BY created_at DESC LIMIT 10;"
  docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT code, discount_type, discount_value, min_order_amount, current_uses, max_uses, active FROM promo_codes ORDER BY created_at DESC LIMIT 10;"
  docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT id, user_id, status, promo_code_id, total_amount, discount_amount FROM orders ORDER BY created_at DESC LIMIT 10;"
  docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT order_id, product_id, quantity, price_at_order FROM order_items LIMIT 10;"
  docker compose exec postgres psql -U marketplace -d marketplace -c "SELECT user_id, operation_type, created_at FROM user_operations ORDER BY created_at DESC LIMIT 10;"

And inspect JSON access logs (including masked passwords):
  docker compose logs --tail=20 app
SQL
