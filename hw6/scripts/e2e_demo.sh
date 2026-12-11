#!/usr/bin/env bash
set -euo pipefail

# End-to-End demonstration covering ALL 8 Rubric Scenarios for SOA HW6 (Smart Warehouse).
# Prerequisite: docker compose up -d --build (all services healthy).

PRODUCER_URL="${PRODUCER_URL:-http://localhost:8087}"
CONSUMER_URL="${CONSUMER_URL:-http://localhost:8088}"
SR_URL="${SR_URL:-http://localhost:8092}"
PROM_URL="${PROM_URL:-http://localhost:9090}"
GRAFANA_URL="${GRAFANA_URL:-http://localhost:3006}"

RUN_ID="$(date +%s)"

banner() {
  echo ""
  echo "========================================================================"
  echo " $1"
  echo "========================================================================"
}

post_json() {
  local url="$1"
  local body="$2"
  curl -fsS -X POST "$url" -H "Content-Type: application/json" -d "$body"
  echo ""
}

wait_consumer() {
  sleep "${1:-2}"
}

assert_eq() {
  local label="$1"
  local actual="$2"
  local expected="$3"
  if [ "$actual" != "$expected" ]; then
    echo "FAIL [$label]: expected '$expected', got '$actual'" >&2
    exit 1
  fi
  echo "OK   [$label]: $actual"
}

banner "Pre-flight Health Checks"
curl -fsS "$PRODUCER_URL/health" && echo ""
curl -fsS "$CONSUMER_URL/health" && echo ""

# ---------------------------------------------------------------------------
# SCENARIO 1: Basic Warehouse Lifecycle (All 8 Event Types)
# ---------------------------------------------------------------------------
banner "Scenario 1: Basic Warehouse Lifecycle (All 8 Event Types)"
SKU1="SKU-DEMO1-${RUN_ID}"
ORD1="ORD-DEMO1-${RUN_ID}"

post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s1-1-${RUN_ID}\",
  \"event_type\": \"PRODUCT_RECEIVED\",
  \"timestamp\": \"2026-04-01T10:00:00Z\",
  \"product_id\": \"${SKU1}\",
  \"zone_id\": \"ZONE-A\",
  \"quantity\": 100
}"
post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s1-2-${RUN_ID}\",
  \"event_type\": \"PRODUCT_MOVED\",
  \"timestamp\": \"2026-04-01T10:01:00Z\",
  \"product_id\": \"${SKU1}\",
  \"zone_id\": \"ZONE-A\",
  \"to_zone_id\": \"ZONE-B\",
  \"quantity\": 30
}"
post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s1-3-${RUN_ID}\",
  \"event_type\": \"PRODUCT_RESERVED\",
  \"timestamp\": \"2026-04-01T10:02:00Z\",
  \"product_id\": \"${SKU1}\",
  \"zone_id\": \"ZONE-A\",
  \"quantity\": 20
}"
post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s1-4-${RUN_ID}\",
  \"event_type\": \"PRODUCT_RELEASED\",
  \"timestamp\": \"2026-04-01T10:03:00Z\",
  \"product_id\": \"${SKU1}\",
  \"zone_id\": \"ZONE-A\",
  \"quantity\": 5
}"
# Wait briefly before cross-partition ORDER_CREATED (partitioned by order_id) so ZONE-B stock is committed
wait_consumer 2
post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s1-5-${RUN_ID}\",
  \"event_type\": \"ORDER_CREATED\",
  \"timestamp\": \"2026-04-01T10:04:00Z\",
  \"order_id\": \"${ORD1}\",
  \"items\": [{\"product_id\": \"${SKU1}\", \"zone_id\": \"ZONE-B\", \"quantity\": 10}]
}"
post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s1-6-${RUN_ID}\",
  \"event_type\": \"ORDER_COMPLETED\",
  \"timestamp\": \"2026-04-01T10:05:00Z\",
  \"order_id\": \"${ORD1}\"
}"
wait_consumer 2
post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s1-7-${RUN_ID}\",
  \"event_type\": \"PRODUCT_SHIPPED\",
  \"timestamp\": \"2026-04-01T10:06:00Z\",
  \"product_id\": \"${SKU1}\",
  \"zone_id\": \"ZONE-A\",
  \"quantity\": 10
}"
post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s1-8-${RUN_ID}\",
  \"event_type\": \"INVENTORY_COUNTED\",
  \"timestamp\": \"2026-04-01T10:07:00Z\",
  \"product_id\": \"${SKU1}\",
  \"zone_id\": \"ZONE-B\",
  \"counted_quantity\": 18
}"

wait_consumer 3
# Expected: ZONE-A avail=45, res=15; ZONE-B avail=18, res=0; total_available=63, total_reserved=15
S1_JSON="$(curl -fsS "$CONSUMER_URL/inventory/product/${SKU1}")"
echo "$S1_JSON"
S1_TOTAL_AVAIL="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['total_available'])" "$S1_JSON")"
S1_TOTAL_RES="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['total_reserved'])" "$S1_JSON")"
assert_eq "Scenario 1 total_available" "$S1_TOTAL_AVAIL" "63"
assert_eq "Scenario 1 total_reserved" "$S1_TOTAL_RES" "15"

docker compose exec -T cassandra-1 cqlsh -e "SELECT product_id, zone_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='${SKU1}';"
docker compose exec -T cassandra-1 cqlsh -e "SELECT order_id, status FROM warehouse.orders_by_id WHERE order_id='${ORD1}';"

# ---------------------------------------------------------------------------
# SCENARIO 2: Idempotency (Duplicate Event Deduplication)
# ---------------------------------------------------------------------------
banner "Scenario 2: Idempotency (Duplicate event_id)"
SKU2="SKU-DEMO2-${RUN_ID}"
DUP_ID="evt-s2-dup-${RUN_ID}"

for attempt in 1 2; do
  post_json "$PRODUCER_URL/events/v1" "{
    \"event_id\": \"${DUP_ID}\",
    \"event_type\": \"PRODUCT_RECEIVED\",
    \"timestamp\": \"2026-04-01T11:00:00Z\",
    \"product_id\": \"${SKU2}\",
    \"zone_id\": \"ZONE-A\",
    \"quantity\": 40
  }"
done

wait_consumer 3
S2_JSON="$(curl -fsS "$CONSUMER_URL/inventory/product/${SKU2}")"
S2_AVAIL="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['total_available'])" "$S2_JSON")"
assert_eq "Scenario 2 idempotent total_available (not 80)" "$S2_AVAIL" "40"
docker compose exec -T cassandra-1 cqlsh -e "SELECT * FROM warehouse.processed_events WHERE event_id='${DUP_ID}';"

# ---------------------------------------------------------------------------
# SCENARIO 3: Denormalized Table Consistency (Logged BATCH)
# ---------------------------------------------------------------------------
banner "Scenario 3: Denormalized Table Consistency across 3 Inventory Tables"
docker compose exec -T cassandra-1 cqlsh -e "SELECT product_id, zone_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='${SKU1}';"
docker compose exec -T cassandra-1 cqlsh -e "SELECT product_id, total_available, total_reserved FROM warehouse.inventory_by_product WHERE product_id='${SKU1}';"
docker compose exec -T cassandra-1 cqlsh -e "SELECT zone_id, product_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-A' AND product_id='${SKU1}';"
docker compose exec -T cassandra-1 cqlsh -e "SELECT zone_id, product_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-B' AND product_id='${SKU1}';"

# ---------------------------------------------------------------------------
# SCENARIO 4: Out-of-Order Events (Timestamp Comparison)
# ---------------------------------------------------------------------------
banner "Scenario 4: Out-of-Order Events (Stale Timestamp Ignored)"
SKU4="SKU-DEMO4-${RUN_ID}"

post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s4-new-${RUN_ID}\",
  \"event_type\": \"INVENTORY_COUNTED\",
  \"timestamp\": \"2026-04-01T12:10:00Z\",
  \"product_id\": \"${SKU4}\",
  \"zone_id\": \"ZONE-A\",
  \"counted_quantity\": 75
}"
wait_consumer 2
post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s4-stale-${RUN_ID}\",
  \"event_type\": \"INVENTORY_COUNTED\",
  \"timestamp\": \"2026-04-01T12:00:00Z\",
  \"product_id\": \"${SKU4}\",
  \"zone_id\": \"ZONE-A\",
  \"counted_quantity\": 10
}"
wait_consumer 2
S4_JSON="$(curl -fsS "$CONSUMER_URL/inventory/product/${SKU4}")"
S4_AVAIL="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['total_available'])" "$S4_JSON")"
assert_eq "Scenario 4 newer state preserved (75, not overwritten by 10)" "$S4_AVAIL" "75"

# ---------------------------------------------------------------------------
# SCENARIO 5: Dead Letter Queue (Invalid Event + Poison Pill Recovery)
# ---------------------------------------------------------------------------
banner "Scenario 5: Dead Letter Queue (Invalid quantity=-5 & Corrupt Bytes)"
SKU5="SKU-DEMO5-${RUN_ID}"

post_json "$PRODUCER_URL/events/raw" "{
  \"event_id\": \"evt-s5-bad-qty-${RUN_ID}\",
  \"event_type\": \"PRODUCT_SHIPPED\",
  \"timestamp\": \"2026-04-01T13:00:00Z\",
  \"product_id\": \"${SKU5}\",
  \"zone_id\": \"ZONE-A\",
  \"quantity\": -5
}"
post_json "$PRODUCER_URL/events/raw" "{
  \"corrupt_bytes\": true,
  \"product_id\": \"${SKU5}\"
}"
post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s5-valid-after-${RUN_ID}\",
  \"event_type\": \"PRODUCT_RECEIVED\",
  \"timestamp\": \"2026-04-01T13:01:00Z\",
  \"product_id\": \"${SKU5}\",
  \"zone_id\": \"ZONE-A\",
  \"quantity\": 25
}"

wait_consumer 3
S5_JSON="$(curl -fsS "$CONSUMER_URL/inventory/product/${SKU5}")"
S5_AVAIL="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['total_available'])" "$S5_JSON")"
assert_eq "Scenario 5 valid event processed after invalid/poison events" "$S5_AVAIL" "25"

echo "Recent DLQ messages from warehouse-events-dlq:"
docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic warehouse-events-dlq \
  --from-beginning \
  --timeout-ms 4000 2>/dev/null | tail -n 5 || true

# ---------------------------------------------------------------------------
# SCENARIO 6: 3-Node Cassandra Fault Tolerance + Consistency Levels
# ---------------------------------------------------------------------------
banner "Scenario 6: 3-Node Cassandra Fault Tolerance & ONE vs QUORUM vs ALL"
echo "1. Cluster status with all 3 nodes UP:"
docker compose exec -T cassandra-1 nodetool status

echo "2. Consistency probe with 3/3 nodes UP (ONE=OK, QUORUM=OK, ALL=OK):"
docker compose exec -T warehouse-consumer python /app/scripts/check_cl.py

echo "3. Stopping cassandra-2..."
docker compose stop cassandra-2
sleep 12
docker compose exec -T cassandra-1 nodetool status

echo "4. Consistency probe with cassandra-2 DOWN (ONE=OK, QUORUM=OK, ALL=FAIL):"
docker compose exec -T warehouse-consumer python /app/scripts/check_cl.py

echo "5. Processing new event with QUORUM while cassandra-2 is DOWN:"
SKU6="SKU-DEMO6-${RUN_ID}"
post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s6-degraded-${RUN_ID}\",
  \"event_type\": \"PRODUCT_RECEIVED\",
  \"timestamp\": \"2026-04-01T14:00:00Z\",
  \"product_id\": \"${SKU6}\",
  \"zone_id\": \"ZONE-C\",
  \"quantity\": 55
}"
wait_consumer 3
S6_JSON="$(curl -fsS "$CONSUMER_URL/inventory/product/${SKU6}?cl=QUORUM")"
S6_AVAIL="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['total_available'])" "$S6_JSON")"
assert_eq "Scenario 6 QUORUM write/read succeeded with 1 node down" "$S6_AVAIL" "55"

echo "6. Restarting cassandra-2 and waiting for ring recovery..."
docker compose start cassandra-2
for i in $(seq 1 30); do
  UN_COUNT="$(docker compose exec -T cassandra-1 nodetool status | grep -c '^UN ' || true)"
  if [ "$UN_COUNT" -ge 3 ]; then
    echo "All 3 Cassandra nodes are UN again!"
    break
  fi
  echo "Waiting for cassandra-2 to rejoin (UN=$UN_COUNT/3)..."
  sleep 5
done
docker compose exec -T cassandra-1 nodetool status
docker compose exec -T cassandra-2 cqlsh -e "SELECT product_id, total_available FROM warehouse.inventory_by_product WHERE product_id='${SKU6}';"

# ---------------------------------------------------------------------------
# SCENARIO 7: Monitoring, /health, /metrics, Consumer Lag Spike & Alert
# ---------------------------------------------------------------------------
banner "Scenario 7: Monitoring, Consumer Lag Spike & Grafana Alert"
echo "Consumer /health:"
curl -fsS "$CONSUMER_URL/health" && echo ""
echo "Consumer /metrics (key rubric metrics):"
curl -fsS "$CONSUMER_URL/metrics" | grep -E '^(consumer_lag|events_processed_total|event_processing_duration_seconds_count|cassandra_write_errors_total)' | head -n 20

echo "Stopping warehouse-consumer to simulate consumer lag spike (> 5)..."
docker compose stop warehouse-consumer

for i in $(seq 1 12); do
  post_json "$PRODUCER_URL/events/v1" "{
    \"event_id\": \"evt-s7-lag-${RUN_ID}-${i}\",
    \"event_type\": \"PRODUCT_RECEIVED\",
    \"timestamp\": \"2026-04-01T15:00:$(printf '%02d' "$i")Z\",
    \"product_id\": \"SKU-LAG-${i}\",
    \"zone_id\": \"ZONE-A\",
    \"quantity\": 1
  }" >/dev/null
done

echo "Waiting 12s for wms-producer lag monitor & Prometheus scrape..."
sleep 12
echo "Broker-observed lag from wms-producer /metrics:"
curl -fsS "$PRODUCER_URL/metrics" | grep '^kafka_consumer_group_lag'
echo "Check Grafana dashboard & ConsumerLagHigh alert at: ${GRAFANA_URL}"

echo "Restarting warehouse-consumer so lag drains back to 0..."
docker compose start warehouse-consumer
sleep 10
curl -fsS "$CONSUMER_URL/health" && echo ""
curl -fsS "$PRODUCER_URL/metrics" | grep '^kafka_consumer_group_lag'

# ---------------------------------------------------------------------------
# SCENARIO 8: Avro Schema Evolution (V1 & V2, BACKWARD Compatibility)
# ---------------------------------------------------------------------------
banner "Scenario 8: Avro Schema Evolution (V1 & V2, BACKWARD)"
echo "Schema Registry versions for warehouse-events-value:"
curl -fsS "$SR_URL/subjects/warehouse-events-value/versions" && echo ""
echo "Schema Registry compatibility config:"
curl -fsS "$SR_URL/config/warehouse-events-value" && echo ""

SKU8_V1="SKU-V1-${RUN_ID}"
SKU8_V2="SKU-V2-${RUN_ID}"

post_json "$PRODUCER_URL/events/v1" "{
  \"event_id\": \"evt-s8-v1-${RUN_ID}\",
  \"event_type\": \"PRODUCT_RECEIVED\",
  \"timestamp\": \"2026-04-01T16:00:00Z\",
  \"product_id\": \"${SKU8_V1}\",
  \"zone_id\": \"ZONE-A\",
  \"quantity\": 10
}"
post_json "$PRODUCER_URL/events/v2" "{
  \"event_id\": \"evt-s8-v2-${RUN_ID}\",
  \"event_type\": \"PRODUCT_RECEIVED\",
  \"timestamp\": \"2026-04-01T16:01:00Z\",
  \"product_id\": \"${SKU8_V2}\",
  \"zone_id\": \"ZONE-A\",
  \"quantity\": 20,
  \"supplier_id\": \"SUP-001\"
}"

wait_consumer 3
V1_RES="$(curl -fsS "$CONSUMER_URL/history/${SKU8_V1}")"
V2_RES="$(curl -fsS "$CONSUMER_URL/history/${SKU8_V2}")"
echo "V1 history: $V1_RES"
echo "V2 history: $V2_RES"

V1_SUP="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['events'][0]['supplier_id'])" "$V1_RES")"
V2_SUP="$(python3 -c "import json,sys; print(json.loads(sys.argv[1])['events'][0]['supplier_id'])" "$V2_RES")"
assert_eq "Scenario 8 V1 supplier_id is None" "$V1_SUP" "None"
assert_eq "Scenario 8 V2 supplier_id is SUP-001" "$V2_SUP" "SUP-001"

docker compose exec -T cassandra-1 cqlsh -e "SELECT product_id, zone_id, available_quantity, last_supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id IN ('${SKU8_V1}', '${SKU8_V2}');"
docker compose exec -T cassandra-1 cqlsh -e "SELECT product_id, event_type, supplier_id, schema_version FROM warehouse.event_history WHERE product_id IN ('${SKU8_V1}', '${SKU8_V2}');"

banner "ALL 8 E2E SCENARIOS PASSED!"
