#!/usr/bin/env python3
"""Live Consistency Level comparison tool (ONE vs QUORUM vs ALL) for 3-node Cassandra.

Run inside the warehouse-consumer container (especially with cassandra-2 stopped):
    docker compose exec warehouse-consumer python /app/scripts/check_cl.py
"""
from __future__ import annotations

import os
import sys
import time
from datetime import datetime, timezone


def main() -> int:
    from cassandra import ConsistencyLevel
    from cassandra.cluster import Cluster
    from cassandra.policies import DCAwareRoundRobinPolicy

    hosts = [
        h.strip()
        for h in os.getenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
        if h.strip()
    ]
    port = int(os.getenv("CASSANDRA_PORT", "9042"))
    dc = os.getenv("CASSANDRA_DC", "dc1")
    keyspace = os.getenv("CASSANDRA_KEYSPACE", "warehouse")

    print(f"Connecting to Cassandra cluster hosts={hosts} dc={dc} keyspace={keyspace}...")
    cluster = Cluster(
        contact_points=hosts,
        port=port,
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc=dc),
        protocol_version=4,
        connect_timeout=5.0,
    )
    session = cluster.connect(keyspace)

    write_stmt = session.prepare(
        "INSERT INTO consistency_probe (probe_id, value, updated_at) VALUES (?, ?, ?)"
    )
    read_stmt = session.prepare(
        "SELECT probe_id, value, updated_at FROM consistency_probe WHERE probe_id = ?"
    )

    levels = [
        ("ONE", ConsistencyLevel.ONE),
        ("QUORUM", ConsistencyLevel.QUORUM),
        ("ALL", ConsistencyLevel.ALL),
    ]

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    print("\n=== Cassandra Consistency Level Test (RF=3) ===")
    print(f"{'LEVEL':<10} | {'WRITE':<10} | {'READ':<10} | DETAILS")
    print("-" * 78)

    for name, cl in levels:
        probe_id = f"cli-probe-{name.lower()}"
        probe_val = f"ts-{int(time.time())}"
        w_status = "OK"
        r_status = "OK"
        details: list[str] = []

        try:
            wb = write_stmt.bind((probe_id, probe_val, now))
            wb.consistency_level = cl
            session.execute(wb, timeout=5.0)
        except Exception as exc:
            w_status = "FAIL"
            details.append(f"write={type(exc).__name__}")

        try:
            rb = read_stmt.bind((probe_id,))
            rb.consistency_level = cl
            row = session.execute(rb, timeout=5.0).one()
            if row:
                details.append(f"val={row.value}")
        except Exception as exc:
            r_status = "FAIL"
            details.append(f"read={type(exc).__name__}")

        print(f"{name:<10} | {w_status:<10} | {r_status:<10} | {', '.join(details)}")

    cluster.shutdown()
    print("-" * 78)
    print("Expected with 3/3 nodes UP:  ONE=OK, QUORUM=OK, ALL=OK")
    print("Expected with 2/3 nodes UP:  ONE=OK, QUORUM=OK, ALL=FAIL (Unavailable)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
