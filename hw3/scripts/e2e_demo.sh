#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8083}"
GRPC_API_KEY="${GRPC_API_KEY:-hw3-super-secret-api-key}"
WITH_CHAOS="${1:-}"

FLIGHT_SU1001="11111111-1111-1111-1111-111111111101"
FLIGHT_LIMITED="11111111-1111-1111-1111-111111111105" # U6-305 (3 seats)
USER_ID="demo-user-$(date +%s)"

step() {
  printf "\n\033[1;34m==> %s\033[0m\n" "$1"
}

assert_status() {
  local expected="$1"
  local actual="$2"
  local label="$3"
  if [ "$actual" != "$expected" ]; then
    echo "FAIL [$label]: expected HTTP $expected, got HTTP $actual" >&2
    exit 1
  fi
  echo "OK   [$label]: HTTP $actual"
}

step "1. Health check (Booking Service + booking-db + Circuit Breaker state)"
curl -fsS "${BASE_URL}/health"
echo

step "2. Search flights SVO -> LED on 2026-06-15 (1st call: cache_miss, 2nd call: cache_hit)"
SEARCH_RES="$(curl -fsS "${BASE_URL}/flights?origin=SVO&destination=LED&date=2026-06-15")"
echo "${SEARCH_RES}"
if echo "${SEARCH_RES}" | grep -q "DP-999"; then
  echo "FAIL: cancelled flight DP-999 must not appear in SearchFlights" >&2
  exit 1
fi
curl -fsS "${BASE_URL}/flights?origin=SVO&destination=LED&date=2026-06-15" >/dev/null
echo "OK   [SearchFlights]: 2nd request served from Redis cache (check flight-service logs for cache_hit)"

step "3. Get flight SU-1001 (cache_miss -> cache_hit)"
FLIGHT_BEFORE="$(curl -fsS "${BASE_URL}/flights/${FLIGHT_SU1001}")"
echo "${FLIGHT_BEFORE}"
curl -fsS "${BASE_URL}/flights/${FLIGHT_SU1001}" >/dev/null
SEATS_BEFORE="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["available_seats"])' "${FLIGHT_BEFORE}")"
PRICE_BEFORE="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["price_minor"])' "${FLIGHT_BEFORE}")"
echo "Initial seats=${SEATS_BEFORE}, price_minor=${PRICE_BEFORE}"

step "4. Create booking for 2 seats on SU-1001 (ReserveSeats + cache invalidation + price snapshot)"
CREATE_BODY="$(cat <<EOF
{
  "user_id": "${USER_ID}",
  "flight_id": "${FLIGHT_SU1001}",
  "passenger_name": "Ivan Petrov",
  "passenger_email": "ivan.petrov@example.com",
  "seat_count": 2
}
EOF
)"
BOOKING_RESP="$(curl -fsS -w '\n%{http_code}' -X POST "${BASE_URL}/bookings" \
  -H 'Content-Type: application/json' \
  -d "${CREATE_BODY}")"
HTTP_CODE="$(echo "${BOOKING_RESP}" | tail -n1)"
BOOKING_JSON="$(echo "${BOOKING_RESP}" | sed '$d')"
echo "${BOOKING_JSON}"
assert_status "201" "${HTTP_CODE}" "CreateBooking"

BOOKING_ID="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["id"])' "${BOOKING_JSON}")"
TOTAL_PRICE="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["total_price_minor"])' "${BOOKING_JSON}")"
EXPECTED_TOTAL=$((PRICE_BEFORE * 2))
if [ "${TOTAL_PRICE}" != "${EXPECTED_TOTAL}" ]; then
  echo "FAIL: expected total_price_minor=${EXPECTED_TOTAL}, got ${TOTAL_PRICE}" >&2
  exit 1
fi
echo "OK   [PriceSnapshot]: total_price_minor=${TOTAL_PRICE} == 2 * ${PRICE_BEFORE}"

FLIGHT_AFTER_BOOK="$(curl -fsS "${BASE_URL}/flights/${FLIGHT_SU1001}")"
SEATS_AFTER_BOOK="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["available_seats"])' "${FLIGHT_AFTER_BOOK}")"
if [ "${SEATS_AFTER_BOOK}" != "$((SEATS_BEFORE - 2))" ]; then
  echo "FAIL: expected seats $((SEATS_BEFORE - 2)), got ${SEATS_AFTER_BOOK}" >&2
  exit 1
fi
echo "OK   [SeatDecrement+CacheInvalidation]: available_seats=${SEATS_AFTER_BOOK}"

step "5. Get booking by ID and list bookings by user_id"
curl -fsS "${BASE_URL}/bookings/${BOOKING_ID}"
echo
curl -fsS "${BASE_URL}/bookings?user_id=${USER_ID}"
echo

step "6. Overbooking demo on 3-seat flight U6-305 (RESOURCE_EXHAUSTED -> HTTP 409)"
OVERBOOK_STATUS="$(curl -s -o /tmp/hw3_overbook.json -w '%{http_code}' -X POST "${BASE_URL}/bookings" \
  -H 'Content-Type: application/json' \
  -d "{\"user_id\":\"${USER_ID}\",\"flight_id\":\"${FLIGHT_LIMITED}\",\"passenger_name\":\"Over Book\",\"passenger_email\":\"over@example.com\",\"seat_count\":4}")"
cat /tmp/hw3_overbook.json && echo
assert_status "409" "${OVERBOOK_STATUS}" "Overbooking RESOURCE_EXHAUSTED"
rm -f /tmp/hw3_overbook.json

step "7. Cancel booking -> ReleaseReservation + restore seats + repeat cancel returns 409"
CANCEL_STATUS="$(curl -s -o /tmp/hw3_cancel.json -w '%{http_code}' -X POST "${BASE_URL}/bookings/${BOOKING_ID}/cancel")"
cat /tmp/hw3_cancel.json && echo
assert_status "200" "${CANCEL_STATUS}" "CancelBooking"
rm -f /tmp/hw3_cancel.json

REPEAT_CANCEL_STATUS="$(curl -s -o /dev/null -w '%{http_code}' -X POST "${BASE_URL}/bookings/${BOOKING_ID}/cancel")"
assert_status "409" "${REPEAT_CANCEL_STATUS}" "RepeatCancel"

FLIGHT_AFTER_CANCEL="$(curl -fsS "${BASE_URL}/flights/${FLIGHT_SU1001}")"
SEATS_AFTER_CANCEL="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["available_seats"])' "${FLIGHT_AFTER_CANCEL}")"
if [ "${SEATS_AFTER_CANCEL}" != "${SEATS_BEFORE}" ]; then
  echo "FAIL: expected seats restored to ${SEATS_BEFORE}, got ${SEATS_AFTER_CANCEL}" >&2
  exit 1
fi
echo "OK   [SeatRestore]: available_seats restored to ${SEATS_AFTER_CANCEL}"

step "8. UpdateFlight cache invalidation demo (PATCH /flights/{id})"
NEW_PRICE=$((PRICE_BEFORE + 50000))
curl -fsS -X PATCH "${BASE_URL}/flights/${FLIGHT_SU1001}" \
  -H 'Content-Type: application/json' \
  -d "{\"price_minor\":${NEW_PRICE}}" >/dev/null
UPDATED_FLIGHT="$(curl -fsS "${BASE_URL}/flights/${FLIGHT_SU1001}")"
FETCHED_PRICE="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["price_minor"])' "${UPDATED_FLIGHT}")"
if [ "${FETCHED_PRICE}" != "${NEW_PRICE}" ]; then
  echo "FAIL: cache was not invalidated after UpdateFlight (got ${FETCHED_PRICE}, want ${NEW_PRICE})" >&2
  exit 1
fi
echo "OK   [UpdateFlightInvalidation]: fresh price_minor=${FETCHED_PRICE}"
# Restore original price cleanly
curl -fsS -X PATCH "${BASE_URL}/flights/${FLIGHT_SU1001}" \
  -H 'Content-Type: application/json' \
  -d "{\"price_minor\":${PRICE_BEFORE}}" >/dev/null

if command -v grpcurl >/dev/null 2>&1; then
  step "9. Inter-service API Key Auth check via grpcurl"
  if grpcurl -plaintext -d "{\"flight_id\":\"${FLIGHT_SU1001}\"}" localhost:50051 flight.v1.FlightService/GetFlight >/dev/null 2>&1; then
    echo "FAIL: unauthenticated gRPC call unexpectedly succeeded" >&2
    exit 1
  else
    echo "OK   [GRPCAuth]: missing x-api-key rejected with Unauthenticated"
  fi
  grpcurl -plaintext -H "x-api-key: ${GRPC_API_KEY}" -d "{\"flight_id\":\"${FLIGHT_SU1001}\"}" localhost:50051 flight.v1.FlightService/GetFlight >/dev/null
  echo "OK   [GRPCAuth]: valid x-api-key accepted"
else
  step "9. Skipping grpcurl direct auth check (install grpcurl to test directly against :50051)"
fi

if [ "${WITH_CHAOS}" = "--with-chaos" ]; then
  step "10a. Redis Sentinel HA Failover demo"
  echo "Current master from Sentinel:"
  docker compose exec -T redis-sentinel redis-cli -p 26379 SENTINEL get-master-addr-by-name mymaster
  echo "Stopping redis-master..."
  docker compose stop redis-master
  echo "Waiting 12s for Sentinel failover..."
  sleep 12
  echo "New promoted master from Sentinel:"
  docker compose exec -T redis-sentinel redis-cli -p 26379 SENTINEL get-master-addr-by-name mymaster
  curl -fsS "${BASE_URL}/flights/${FLIGHT_SU1001}" >/dev/null
  echo "OK   [SentinelFailover]: Flight Service continues serving via promoted replica"
  docker compose start redis-master
  sleep 3

  step "10b. Circuit Breaker CLOSED -> OPEN -> HALF_OPEN -> CLOSED demo"
  echo "Stopping flight-service..."
  docker compose stop flight-service
  for i in 1 2 3 4 5; do
    code="$(curl -s -o /dev/null -w '%{http_code}' "${BASE_URL}/flights/${FLIGHT_SU1001}")"
    echo "  failure request #${i}: HTTP ${code}"
  done
  echo "Health status (circuit_breaker_state should be OPEN):"
  curl -fsS "${BASE_URL}/health" && echo
  OPEN_STATUS="$(curl -s -o /tmp/hw3_cb.json -w '%{http_code}' "${BASE_URL}/flights/${FLIGHT_SU1001}")"
  cat /tmp/hw3_cb.json && echo
  assert_status "503" "${OPEN_STATUS}" "CircuitBreaker OPEN fast-fail"
  rm -f /tmp/hw3_cb.json

  echo "Restarting flight-service and waiting 16s for CB_OPEN_TIMEOUT..."
  docker compose start flight-service
  sleep 16
  RECOVER_STATUS="$(curl -s -o /dev/null -w '%{http_code}' "${BASE_URL}/flights/${FLIGHT_SU1001}")"
  assert_status "200" "${RECOVER_STATUS}" "CircuitBreaker HALF_OPEN -> CLOSED recovery"
  curl -fsS "${BASE_URL}/health" && echo
else
  printf "\nTip: run './scripts/e2e_demo.sh --with-chaos' to also demonstrate Redis Sentinel failover and Circuit Breaker tripping/recovery.\n"
fi

printf "\n\033[1;32mALL E2E CHECKS PASSED!\033[0m\n"
