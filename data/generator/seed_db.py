#!/usr/bin/env python3
"""
Idempotent Postgres seeder for Capstone Day 28.
Loads generated accounts, orders, and credit_requests into Postgres db `capstone`.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import psycopg


def load_json(path: Path) -> list[dict]:
    return json.loads(path.read_text(encoding="utf-8"))


def seed_database(dsn: str, data_dir: Path, truncate: bool = False) -> None:
    accounts = load_json(data_dir / "accounts.json")
    orders = load_json(data_dir / "orders.json")
    credit_requests = load_json(data_dir / "credit_requests.json")

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            if truncate:
                cur.execute("TRUNCATE TABLE erp.credit_requests, erp.orders, crm.accounts CASCADE;")

            cur.executemany(
                """
                INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at)
                VALUES (%(id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s, %(credit_vnd)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                accounts,
            )

            cur.executemany(
                """
                INSERT INTO erp.orders (id, account_id, amount_vnd, status, updated_at)
                VALUES (%(id)s, %(account_id)s, %(amount_vnd)s, %(status)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                orders,
            )

            cur.executemany(
                """
                INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                VALUES (%(id)s, %(account_id)s, %(requested_vnd)s, %(reason)s, %(status)s, %(idempotency_key)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                credit_requests,
            )
        conn.commit()

    print(
        f"Seeded capstone DB (idempotent): "
        f"{len(accounts)} accounts, {len(orders)} orders, {len(credit_requests)} credit_requests."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed Postgres capstone DB from generated JSON")
    parser.add_argument("--data-dir", type=Path, default=Path("data/generated"))
    parser.add_argument("--truncate", action="store_true", help="Truncate source tables before seeding")
    parser.add_argument(
        "--dsn",
        default=os.environ.get(
            "SEED_DB_DSN",
            f"postgresql://postgres:{os.environ.get('PG_ADMIN_PASSWORD', '')}@postgres:5432/capstone",
        ),
    )
    args = parser.parse_args()
    seed_database(args.dsn, args.data_dir, truncate=args.truncate)


if __name__ == "__main__":
    main()
