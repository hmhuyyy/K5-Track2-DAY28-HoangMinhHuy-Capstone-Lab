#!/usr/bin/env python3
"""Idempotent deterministic seeder for PostgreSQL (`capstone`) and `documents.json`."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from services.data_gen.generator import dataset_checksum, generate_dataset


def write_documents_json(documents: list[dict], out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    content = json.dumps(documents, ensure_ascii=False, indent=2) + "\n"
    out_path.write_text(content, encoding="utf-8")


def seed_postgres(dsn: str, dataset: dict, force: bool = False) -> dict[str, int]:
    import psycopg

    with psycopg.connect(dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM crm.accounts")
            existing_accounts = cur.fetchone()[0]
            if existing_accounts > 0 and not force:
                cur.execute("SELECT COUNT(*) FROM erp.orders")
                existing_orders = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM erp.credit_requests")
                existing_reqs = cur.fetchone()[0]
                print(
                    f"[seed] Postgres already seeded "
                    f"(accounts={existing_accounts}, orders={existing_orders}, credit_requests={existing_reqs}); skipping."
                )
                return {
                    "accounts": existing_accounts,
                    "orders": existing_orders,
                    "credit_requests": existing_reqs,
                }

            if force:
                cur.execute("TRUNCATE erp.credit_requests, erp.orders, crm.accounts RESTART IDENTITY CASCADE")

            cur.executemany(
                """
                INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at)
                VALUES (%(id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s, %(credit_vnd)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                dataset["accounts"],
            )
            cur.executemany(
                """
                INSERT INTO erp.orders (id, account_id, amount_vnd, status, updated_at)
                VALUES (%(id)s, %(account_id)s, %(amount_vnd)s, %(status)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                dataset["orders"],
            )
            cur.executemany(
                """
                INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                VALUES (%(id)s, %(account_id)s, %(requested_vnd)s, %(reason)s, %(status)s, %(idempotency_key)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                dataset["credit_requests"],
            )
        conn.commit()
    counts = {
        "accounts": len(dataset["accounts"]),
        "orders": len(dataset["orders"]),
        "credit_requests": len(dataset["credit_requests"]),
    }
    print(f"[seed] Inserted into Postgres: {counts}")
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed deterministic Capstone Day 28 dataset.")
    parser.add_argument("--seed", type=int, default=int(os.environ.get("DATA_SEED", "20260428")))
    parser.add_argument("--host", default=os.environ.get("PG_HOST", "postgres"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PG_PORT", "5432")))
    parser.add_argument("--db", default=os.environ.get("PG_DB", "capstone"))
    parser.add_argument("--user", default=os.environ.get("PG_USER", "postgres"))
    parser.add_argument("--password", default=os.environ.get("PG_ADMIN_PASSWORD", ""))
    parser.add_argument("--docs-out", default="data/generated/documents.json")
    parser.add_argument("--docs-only", action="store_true")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    dataset = generate_dataset(seed=args.seed)
    chk = dataset_checksum(dataset)
    print(f"[seed] seed={args.seed} sha256={chk} docs={len(dataset['documents'])}")

    docs_path = Path(args.docs_out)
    write_documents_json(dataset["documents"], docs_path)
    print(f"[seed] Wrote {len(dataset['documents'])} policy documents -> {docs_path}")

    if not args.docs_only:
        if not args.password:
            print("[seed] ERROR: PG_ADMIN_PASSWORD not set", file=sys.stderr)
            raise SystemExit(1)
        dsn = f"postgresql://{args.user}:{args.password}@{args.host}:{args.port}/{args.db}"
        seed_postgres(dsn, dataset, force=args.force)


if __name__ == "__main__":
    main()
