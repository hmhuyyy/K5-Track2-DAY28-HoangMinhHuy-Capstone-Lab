"""Core Medallion Lakehouse (Bronze -> Silver -> Contract -> Gold -> Publish) and Docs->Qdrant engine.

Stateless: all pipeline state lives in Delta tables and JSON artifacts on MinIO bucket `lake`
(or a local directory during offline unit tests).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import duckdb
import pyarrow as pa
import yaml
from deltalake import DeltaTable, write_deltalake

CDC_TOPICS = {
    "vin.crm.accounts": ("accounts", "C"),
    "vin.erp.orders": ("orders", "O"),
    "vin.erp.credit_requests": ("credit_requests", "R"),
}

VALID_OPS = {"c", "r", "u", "d"}
VALID_DOC_ROLES = {"viewer", "analyst", "admin"}
VALID_DOC_CATEGORIES = {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}
DOC_ID_RE = re.compile(r"^DOC-[A-Z0-9]+-\d+$")
EMBEDDING_DIM = 384

BRONZE_CDC_SCHEMA = pa.schema(
    [
        ("topic", pa.string()),
        ("offset_id", pa.int64()),
        ("key_id", pa.string()),
        ("op", pa.string()),
        ("after_json", pa.string()),
        ("source_ms", pa.int64()),
    ]
)

SILVER_SCHEMAS = {
    "accounts": pa.schema(
        [
            ("id", pa.string()),
            ("display_name", pa.string()),
            ("region", pa.string()),
            ("segment", pa.string()),
            ("status", pa.string()),
            ("credit_vnd", pa.int64()),
            ("updated_at", pa.string()),
        ]
    ),
    "orders": pa.schema(
        [
            ("id", pa.string()),
            ("account_id", pa.string()),
            ("amount_vnd", pa.int64()),
            ("status", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
    "credit_requests": pa.schema(
        [
            ("id", pa.string()),
            ("account_id", pa.string()),
            ("requested_vnd", pa.int64()),
            ("reason", pa.string()),
            ("status", pa.string()),
            ("idempotency_key", pa.string()),
            ("updated_at", pa.string()),
        ]
    ),
}

BRONZE_DOCS_SCHEMA = pa.schema(
    [
        ("doc_id", pa.string()),
        ("revision", pa.string()),
        ("doc_json", pa.string()),
        ("active", pa.bool_()),
        ("ingested_at", pa.string()),
    ]
)

SILVER_DOCS_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("title", pa.string()),
        ("category", pa.string()),
        ("min_role", pa.string()),
        ("content", pa.string()),
        ("revision", pa.string()),
    ]
)


class ContractViolationError(Exception):
    def __init__(self, message: str, failed: list[dict[str, Any]], report_path: str = "") -> None:
        super().__init__(message)
        self.message = message
        self.failed = failed
        self.report_path = report_path


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def doc_point_id(doc_id: str) -> int:
    """Deterministic uint64 point ID for Qdrant derived from doc_id."""
    return int(hashlib.sha256(doc_id.encode("utf-8")).hexdigest()[:15], 16)


def _normalize_ts(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, (int, float)):
        # Debezium microsecond or millisecond epoch
        if val > 1e14:
            dt = datetime.fromtimestamp(val / 1_000_000, tz=timezone.utc)
        elif val > 1e11:
            dt = datetime.fromtimestamp(val / 1_000, tz=timezone.utc)
        else:
            dt = datetime.fromtimestamp(val, tz=timezone.utc)
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(val)


def validate_cdc_envelope(
    topic: str,
    offset_id: int,
    key_raw: bytes | str | dict | None,
    value_raw: bytes | str | dict | None,
) -> tuple[str, dict[str, Any]]:
    """Validate a Kafka Debezium record envelope.

    Returns:
      - ("ok", bronze_row)
      - ("tombstone", bronze_row)
      - ("quarantine", error_record)
    """
    if topic not in CDC_TOPICS:
        return "quarantine", {"topic": topic, "offset_id": offset_id, "reason": "unknown_topic"}

    _, prefix = CDC_TOPICS[topic]

    # Parse key
    key_id = ""
    try:
        if isinstance(key_raw, bytes):
            key_str = key_raw.decode("utf-8")
            parsed_key = json.loads(key_str) if key_str.startswith("{") else key_str
        elif isinstance(key_raw, str):
            parsed_key = json.loads(key_raw) if key_raw.startswith("{") else key_raw
        else:
            parsed_key = key_raw

        if isinstance(parsed_key, dict):
            if "payload" in parsed_key and isinstance(parsed_key["payload"], dict):
                key_id = str(parsed_key["payload"].get("id", ""))
            else:
                key_id = str(parsed_key.get("id", ""))
        elif parsed_key is not None:
            key_id = str(parsed_key)
    except Exception as exc:
        return "quarantine", {"topic": topic, "offset_id": offset_id, "reason": f"invalid_key:{exc}"}

    if not re.match(rf"^{prefix}-\d+$", key_id):
        return "quarantine", {
            "topic": topic,
            "offset_id": offset_id,
            "key_id": key_id,
            "reason": f"invalid_key_format:expected_{prefix}-<digits>",
        }

    # Debezium tombstone (value is None or empty)
    if value_raw is None or value_raw == b"" or value_raw == "":
        return "tombstone", {
            "topic": topic,
            "offset_id": int(offset_id),
            "key_id": key_id,
            "op": "tombstone",
            "after_json": "",
            "source_ms": 0,
        }

    # Parse value envelope
    try:
        if isinstance(value_raw, bytes):
            val_obj = json.loads(value_raw.decode("utf-8"))
        elif isinstance(value_raw, str):
            val_obj = json.loads(value_raw)
        elif isinstance(value_raw, dict):
            val_obj = value_raw
        else:
            raise ValueError("unsupported value type")
    except Exception as exc:
        return "quarantine", {
            "topic": topic,
            "offset_id": offset_id,
            "key_id": key_id,
            "reason": f"invalid_json:{exc}",
        }

    payload = val_obj.get("payload", val_obj) if isinstance(val_obj, dict) else None
    if not isinstance(payload, dict):
        return "quarantine", {
            "topic": topic,
            "offset_id": offset_id,
            "key_id": key_id,
            "reason": "missing_payload_object",
        }

    op = payload.get("op")
    if op not in VALID_OPS:
        return "quarantine", {
            "topic": topic,
            "offset_id": offset_id,
            "key_id": key_id,
            "reason": f"invalid_op:{op}",
        }

    after = payload.get("after")
    if op != "d" and not isinstance(after, dict):
        return "quarantine", {
            "topic": topic,
            "offset_id": offset_id,
            "key_id": key_id,
            "reason": "missing_after_for_non_delete",
        }

    if op != "d" and str(after.get("id", "")) != key_id:
        return "quarantine", {
            "topic": topic,
            "offset_id": offset_id,
            "key_id": key_id,
            "reason": f"key_id_mismatch:{after.get('id')}",
        }

    source_block = payload.get("source") or {}
    source_ms = int(source_block.get("ts_ms") or payload.get("ts_ms") or 0)
    after_json = "" if op == "d" else json.dumps(after, ensure_ascii=False, sort_keys=True)

    return "ok", {
        "topic": topic,
        "offset_id": int(offset_id),
        "key_id": key_id,
        "op": op,
        "after_json": after_json,
        "source_ms": source_ms,
    }


@dataclass
class LakeStore:
    """Unified Delta + JSON object storage targeting MinIO S3 or a local directory (tests)."""

    bucket: str = "lake"
    endpoint_url: str | None = None
    access_key: str | None = None
    secret_key: str | None = None
    local_root: Path | None = None

    def _s3_client(self):
        import boto3

        return boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
            region_name="us-east-1",
        )

    def storage_options(self) -> dict[str, str] | None:
        if self.local_root is not None:
            return None
        return {
            "AWS_ENDPOINT_URL": self.endpoint_url or "http://minio:9000",
            "AWS_ACCESS_KEY_ID": self.access_key or "",
            "AWS_SECRET_ACCESS_KEY": self.secret_key or "",
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true",
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        }

    def table_uri(self, rel_path: str) -> str:
        rel = rel_path.strip("/")
        if self.local_root is not None:
            return str((self.local_root / rel).resolve())
        return f"s3://{self.bucket}/{rel}"

    def table_exists(self, rel_path: str) -> bool:
        try:
            DeltaTable(self.table_uri(rel_path), storage_options=self.storage_options())
            return True
        except Exception:
            return False

    def open_table(self, rel_path: str, version: int | None = None) -> DeltaTable:
        return DeltaTable(
            self.table_uri(rel_path),
            version=version,
            storage_options=self.storage_options(),
        )

    def read_arrow(self, rel_path: str, version: int | None = None) -> pa.Table | None:
        try:
            dt = self.open_table(rel_path, version=version)
            return dt.to_pyarrow_table()
        except Exception:
            return None

    def write_delta(self, rel_path: str, table: pa.Table, mode: str = "overwrite") -> int:
        uri = self.table_uri(rel_path)
        if self.local_root is not None:
            Path(uri).parent.mkdir(parents=True, exist_ok=True)
        write_deltalake(
            uri,
            table,
            mode=mode,
            storage_options=self.storage_options(),
        )
        dt = self.open_table(rel_path)
        return dt.version()

    def put_json(self, key: str, payload: Any) -> str:
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        rel = key.lstrip("/")
        if self.local_root is not None:
            path = self.local_root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body)
            return str(path)
        self._s3_client().put_object(
            Bucket=self.bucket,
            Key=rel,
            Body=body,
            ContentType="application/json",
        )
        return f"s3://{self.bucket}/{rel}"

    def get_json(self, key: str) -> Any | None:
        rel = key.lstrip("/")
        if self.local_root is not None:
            path = self.local_root / rel
            if not path.exists():
                return None
            return json.loads(path.read_text(encoding="utf-8"))
        try:
            obj = self._s3_client().get_object(Bucket=self.bucket, Key=rel)
            return json.loads(obj["Body"].read().decode("utf-8"))
        except Exception:
            return None

    def list_keys(self, prefix: str) -> list[str]:
        rel = prefix.lstrip("/")
        if self.local_root is not None:
            base = self.local_root / rel
            if not base.exists():
                return []
            if base.is_file():
                return [rel]
            return sorted(
                str(p.relative_to(self.local_root)).replace("\\", "/")
                for p in base.rglob("*.json")
                if p.is_file()
            )
        client = self._s3_client()
        keys: list[str] = []
        paginator = client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=rel):
            for item in page.get("Contents", []):
                keys.append(item["Key"])
        return sorted(keys)


class LakehouseEngine:
    """Executes all 5 CDC Lakehouse steps and 4 RAG Document steps with OpenLineage tracking."""

    def __init__(
        self,
        store: LakeStore,
        contracts_path: Path,
        confirmed_statuses: tuple[str, ...] = ("confirmed", "paid"),
    ) -> None:
        self.store = store
        self.contracts_path = contracts_path
        self.confirmed_statuses = confirmed_statuses

    def emit_lineage(
        self,
        step: str,
        event_type: str,
        run_id: str,
        inputs: list[str] | None = None,
        outputs: list[tuple[str, int | None]] | None = None,
        error_message: str | None = None,
    ) -> str:
        now = datetime.now(timezone.utc)
        day_dir = now.strftime("%Y%m%d")
        ts_slug = now.strftime("%Y%m%dT%H%M%S%fZ")
        event_uuid = str(uuid.uuid4())
        event = {
            "eventType": event_type,
            "eventTime": now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "producer": "https://vin-day28.local/pipeline",
            "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
            "run": {
                "runId": run_id,
                "facets": (
                    {"errorMessage": {"message": error_message, "programmingLanguage": "PYTHON"}}
                    if error_message
                    else {}
                ),
            },
            "job": {"namespace": "vin-day28", "name": step},
            "inputs": [{"namespace": "vin-day28", "name": name} for name in (inputs or [])],
            "outputs": [
                {
                    "namespace": "vin-day28",
                    "name": name,
                    "facets": (
                        {"outputStatistics": {"rowCount": int(rc)}}
                        if rc is not None
                        else {}
                    ),
                }
                for name, rc in (outputs or [])
            ],
        }
        key = f"lineage/{day_dir}/{ts_slug}_{step}_{event_type}_{event_uuid[:8]}.json"
        return self.store.put_json(key, event)

    def get_max_bronze_offsets(self) -> dict[str, int]:
        tbl = self.store.read_arrow("bronze/cdc")
        offsets = {topic: -1 for topic in CDC_TOPICS}
        if tbl is None or tbl.num_rows == 0:
            return offsets
        con = duckdb.connect(":memory:")
        con.register("bronze_cdc", tbl)
        rows = con.execute("SELECT topic, MAX(offset_id) FROM bronze_cdc GROUP BY topic").fetchall()
        con.close()
        for topic, max_off in rows:
            if topic in offsets and max_off is not None:
                offsets[topic] = int(max_off)
        return offsets

    def step_bronze(
        self,
        run_id: str,
        fetch_records: Callable[[dict[str, int]], list[tuple[str, int, Any, Any]]],
    ) -> dict[str, Any]:
        self.emit_lineage("bronze", "START", run_id, inputs=list(CDC_TOPICS.keys()))
        try:
            max_offsets = self.get_max_bronze_offsets()
            raw_records = fetch_records(max_offsets)
            valid_rows: list[dict[str, Any]] = []
            quarantined: list[dict[str, Any]] = []

            for topic, offset_id, key_raw, value_raw in raw_records:
                if int(offset_id) <= max_offsets.get(topic, -1):
                    continue
                status, rec = validate_cdc_envelope(topic, offset_id, key_raw, value_raw)
                if status in ("ok", "tombstone"):
                    valid_rows.append(rec)
                else:
                    quarantined.append(rec)

            if quarantined:
                q_key = f"quarantine/{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_bronze_{run_id}.json"
                self.store.put_json(q_key, {"step": "bronze", "run_id": run_id, "records": quarantined})

            if not valid_rows:
                self.emit_lineage("bronze", "COMPLETE", run_id, outputs=[("bronze/cdc", 0)])
                return {
                    "changed": False,
                    "rows": 0,
                    "quarantined": len(quarantined),
                    "offsets": max_offsets,
                }

            arrow_tbl = pa.Table.from_pylist(valid_rows, schema=BRONZE_CDC_SCHEMA)
            self.store.write_delta("bronze/cdc", arrow_tbl, mode="append")
            new_offsets = self.get_max_bronze_offsets()
            self.emit_lineage(
                "bronze",
                "COMPLETE",
                run_id,
                inputs=list(CDC_TOPICS.keys()),
                outputs=[("bronze/cdc", len(valid_rows))],
            )
            return {
                "changed": True,
                "rows": len(valid_rows),
                "quarantined": len(quarantined),
                "offsets": new_offsets,
            }
        except Exception as exc:
            self.emit_lineage("bronze", "FAIL", run_id, error_message=str(exc))
            raise

    def step_silver(self, run_id: str) -> dict[str, Any]:
        self.emit_lineage("silver", "START", run_id, inputs=["bronze/cdc"])
        try:
            bronze_tbl = self.store.read_arrow("bronze/cdc")
            if bronze_tbl is None:
                bronze_tbl = pa.Table.from_pylist([], schema=BRONZE_CDC_SCHEMA)

            con = duckdb.connect(":memory:")
            con.register("bronze_cdc", bronze_tbl)

            counts: dict[str, int] = {}
            outputs: list[tuple[str, int]] = []

            for topic, (table_name, _) in CDC_TOPICS.items():
                latest = con.execute(
                    """
                    WITH ranked AS (
                        SELECT
                            key_id,
                            op,
                            after_json,
                            ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
                        FROM bronze_cdc
                        WHERE topic = ?
                    )
                    SELECT key_id, op, after_json
                    FROM ranked
                    WHERE rn = 1 AND op NOT IN ('d', 'tombstone') AND after_json IS NOT NULL AND after_json != ''
                    ORDER BY key_id
                    """,
                    [topic],
                ).fetchall()

                parsed_rows: list[dict[str, Any]] = []
                for _, _, after_str in latest:
                    obj = json.loads(after_str)
                    if table_name == "accounts":
                        parsed_rows.append(
                            {
                                "id": str(obj.get("id", "")),
                                "display_name": str(obj.get("display_name", "")),
                                "region": str(obj.get("region", "")),
                                "segment": str(obj.get("segment", "")),
                                "status": str(obj.get("status", "")),
                                "credit_vnd": int(obj.get("credit_vnd", 0)),
                                "updated_at": _normalize_ts(obj.get("updated_at")),
                            }
                        )
                    elif table_name == "orders":
                        parsed_rows.append(
                            {
                                "id": str(obj.get("id", "")),
                                "account_id": str(obj.get("account_id", "")),
                                "amount_vnd": int(obj.get("amount_vnd", 0)),
                                "status": str(obj.get("status", "")),
                                "updated_at": _normalize_ts(obj.get("updated_at")),
                            }
                        )
                    elif table_name == "credit_requests":
                        parsed_rows.append(
                            {
                                "id": str(obj.get("id", "")),
                                "account_id": str(obj.get("account_id", "")),
                                "requested_vnd": int(obj.get("requested_vnd", 0)),
                                "reason": str(obj.get("reason", "")),
                                "status": str(obj.get("status", "")),
                                "idempotency_key": str(obj.get("idempotency_key", "")),
                                "updated_at": _normalize_ts(obj.get("updated_at")),
                            }
                        )

                schema = SILVER_SCHEMAS[table_name]
                out_tbl = pa.Table.from_pylist(parsed_rows, schema=schema)
                self.store.write_delta(f"silver/{table_name}", out_tbl, mode="overwrite")
                counts[table_name] = len(parsed_rows)
                outputs.append((f"silver/{table_name}", len(parsed_rows)))

            con.close()
            self.emit_lineage("silver", "COMPLETE", run_id, inputs=["bronze/cdc"], outputs=outputs)
            return {"changed": True, "counts": counts}
        except Exception as exc:
            self.emit_lineage("silver", "FAIL", run_id, error_message=str(exc))
            raise

    def step_contract(self, run_id: str) -> dict[str, Any]:
        inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
        self.emit_lineage("contract", "START", run_id, inputs=inputs)
        try:
            spec = yaml.safe_load(self.contracts_path.read_text(encoding="utf-8"))
            con = duckdb.connect(":memory:")
            for name in ("accounts", "orders", "credit_requests"):
                tbl = self.store.read_arrow(f"silver/{name}")
                if tbl is None:
                    tbl = pa.Table.from_pylist([], schema=SILVER_SCHEMAS[name])
                con.register(f"silver_{name}", tbl)

            results: list[dict[str, Any]] = []
            failed: list[dict[str, Any]] = []
            for dataset_block in spec.get("datasets", []):
                ds_name = dataset_block["name"]
                if ds_name == "silver_documents":
                    continue
                for chk in dataset_block.get("checks", []):
                    sql = chk["sql"]
                    cnt = int(con.execute(sql).fetchone()[0])
                    entry = {
                        "dataset": ds_name,
                        "name": chk["name"],
                        "description": chk.get("description", ""),
                        "violations": cnt,
                        "passed": cnt == 0,
                    }
                    results.append(entry)
                    if cnt > 0:
                        failed.append(entry)
            con.close()

            ts_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            report = {
                "run_id": run_id,
                "checked_at": utc_now_iso(),
                "ok": len(failed) == 0,
                "total_checks": len(results),
                "failed_count": len(failed),
                "results": results,
            }
            report_path = self.store.put_json(f"contracts/{ts_slug}_contract_{run_id}.json", report)

            if failed:
                self.store.put_json(
                    f"quarantine/{ts_slug}_contract_{run_id}.json",
                    {"step": "contract", "run_id": run_id, "failed": failed},
                )
                self.emit_lineage(
                    "contract",
                    "FAIL",
                    run_id,
                    inputs=inputs,
                    error_message=f"{len(failed)} contract check(s) failed",
                )
                raise ContractViolationError(
                    message=f"Data contract failed: {len(failed)} violation(s)",
                    failed=failed,
                    report_path=report_path,
                )

            self.emit_lineage(
                "contract",
                "COMPLETE",
                run_id,
                inputs=inputs,
                outputs=[("contracts/report", len(results))],
            )
            return {"ok": True, "changed": True, "checks": len(results), "report_path": report_path}
        except ContractViolationError:
            raise
        except Exception as exc:
            self.emit_lineage("contract", "FAIL", run_id, error_message=str(exc))
            raise

    def step_gold(self, run_id: str) -> dict[str, Any]:
        inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
        self.emit_lineage("gold", "START", run_id, inputs=inputs)
        try:
            con = duckdb.connect(":memory:")
            for name in ("accounts", "orders", "credit_requests"):
                tbl = self.store.read_arrow(f"silver/{name}")
                if tbl is None:
                    tbl = pa.Table.from_pylist([], schema=SILVER_SCHEMAS[name])
                con.register(f"silver_{name}", tbl)

            statuses_sql = ", ".join(f"'{s}'" for s in self.confirmed_statuses)
            facts_arrow = con.execute(
                f"""
                WITH order_agg AS (
                    SELECT
                        account_id,
                        COUNT(*) FILTER (WHERE status IN ({statuses_sql}))::INTEGER AS confirmed_order_count,
                        COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ({statuses_sql})), 0)::BIGINT AS confirmed_total_vnd
                    FROM silver_orders
                    GROUP BY account_id
                ),
                req_agg AS (
                    SELECT
                        account_id,
                        COUNT(*) FILTER (WHERE status = 'submitted')::INTEGER AS open_credit_request_count
                    FROM silver_credit_requests
                    GROUP BY account_id
                )
                SELECT
                    a.id AS account_id,
                    a.display_name,
                    a.region,
                    a.segment,
                    a.status,
                    a.credit_vnd::BIGINT AS credit_vnd,
                    COALESCE(o.confirmed_order_count, 0)::INTEGER AS confirmed_order_count,
                    COALESCE(o.confirmed_total_vnd, 0)::BIGINT AS confirmed_total_vnd,
                    COALESCE(r.open_credit_request_count, 0)::INTEGER AS open_credit_request_count
                FROM silver_accounts a
                LEFT JOIN order_agg o ON o.account_id = a.id
                LEFT JOIN req_agg r ON r.account_id = a.id
                ORDER BY a.id
                """
            ).fetch_arrow_table()

            con.register("gold_account_facts", facts_arrow)
            region_arrow = con.execute(
                """
                SELECT
                    region,
                    COUNT(*)::INTEGER AS account_count,
                    COUNT(*) FILTER (WHERE status = 'active')::INTEGER AS active_account_count,
                    COALESCE(SUM(credit_vnd), 0)::BIGINT AS total_credit_vnd,
                    COALESCE(SUM(confirmed_order_count), 0)::INTEGER AS confirmed_order_count,
                    COALESCE(SUM(confirmed_total_vnd), 0)::BIGINT AS confirmed_total_vnd,
                    COALESCE(SUM(open_credit_request_count), 0)::INTEGER AS open_credit_request_count
                FROM gold_account_facts
                GROUP BY region
                ORDER BY region
                """
            ).fetch_arrow_table()
            con.close()

            facts_delta_ver = self.store.write_delta("gold/account_facts", facts_arrow, mode="overwrite")
            region_delta_ver = self.store.write_delta("gold/region_summary", region_arrow, mode="overwrite")
            gold_version = facts_delta_ver + 1

            self.emit_lineage(
                "gold",
                "COMPLETE",
                run_id,
                inputs=inputs,
                outputs=[
                    ("gold/account_facts", facts_arrow.num_rows),
                    ("gold/region_summary", region_arrow.num_rows),
                ],
            )
            return {
                "changed": True,
                "gold_version": gold_version,
                "region_version": region_delta_ver + 1,
                "account_facts_rows": facts_arrow.num_rows,
                "region_summary_rows": region_arrow.num_rows,
            }
        except Exception as exc:
            self.emit_lineage("gold", "FAIL", run_id, error_message=str(exc))
            raise

    def step_publish(
        self,
        run_id: str,
        pg_upsert_fn: Callable[[list[dict[str, Any]], int], None] | None = None,
    ) -> dict[str, Any]:
        self.emit_lineage("publish", "START", run_id, inputs=["gold/account_facts", "gold/region_summary"])
        try:
            dt = self.store.open_table("gold/account_facts")
            facts_delta_ver = dt.version()
            gold_version = facts_delta_ver + 1
            facts_rows = dt.to_pyarrow_table().to_pylist()

            # Region summary latest delta version
            region_dt = self.store.open_table("gold/region_summary")
            region_delta_ver = region_dt.version()

            # Compute CDC delay from latest non-zero source_ms in bronze/cdc
            cdc_delay = 0.0
            bronze_tbl = self.store.read_arrow("bronze/cdc")
            if bronze_tbl is not None and bronze_tbl.num_rows > 0:
                con = duckdb.connect(":memory:")
                con.register("bronze_cdc", bronze_tbl)
                max_src_ms = con.execute("SELECT MAX(source_ms) FROM bronze_cdc WHERE source_ms > 0").fetchone()[0]
                con.close()
                if max_src_ms:
                    cdc_delay = max(0.0, (time.time() * 1000.0 - float(max_src_ms)) / 1000.0)

            if pg_upsert_fn is not None:
                pg_upsert_fn(facts_rows, gold_version)

            now_epoch = time.time()
            manifest = {
                "gold_version": gold_version,
                "account_facts_delta_version": facts_delta_ver,
                "region_summary_delta_version": region_delta_ver,
                "published_at": utc_now_iso(),
                "published_epoch": now_epoch,
                "cdc_delay_seconds": round(cdc_delay, 3),
                "account_count": len(facts_rows),
                "confirmed_statuses": list(self.confirmed_statuses),
                "run_id": run_id,
            }
            self.store.put_json("manifests/latest.json", manifest)
            self.emit_lineage(
                "publish",
                "COMPLETE",
                run_id,
                inputs=["gold/account_facts"],
                outputs=[("serving.account_features", len(facts_rows))],
            )
            return {"changed": True, **manifest}
        except Exception as exc:
            self.emit_lineage("publish", "FAIL", run_id, error_message=str(exc))
            raise

    # -------------------- DOCS -> QDRANT STEPS --------------------

    def step_docs_bronze(self, run_id: str, docs_json_path: Path) -> dict[str, Any]:
        self.emit_lineage("docs_bronze", "START", run_id, inputs=[str(docs_json_path)])
        try:
            docs = json.loads(docs_json_path.read_text(encoding="utf-8"))
            existing = self.store.read_arrow("bronze/documents")
            seen_revisions: set[tuple[str, str, bool]] = set()
            latest_active_ids: set[str] = set()
            if existing is not None and existing.num_rows > 0:
                con = duckdb.connect(":memory:")
                con.register("bdocs", existing)
                for row in con.execute(
                    """
                    WITH ranked AS (
                        SELECT doc_id, revision, active,
                               ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_at DESC) AS rn
                        FROM bdocs
                    )
                    SELECT doc_id, revision, active FROM ranked WHERE rn = 1
                    """
                ).fetchall():
                    seen_revisions.add((row[0], row[1], bool(row[2])))
                    if row[2]:
                        latest_active_ids.add(row[0])
                con.close()

            now = utc_now_iso()
            current_ids: set[str] = set()
            new_rows: list[dict[str, Any]] = []
            for doc in docs:
                doc_id = str(doc.get("id", ""))
                current_ids.add(doc_id)
                canonical = json.dumps(doc, ensure_ascii=False, sort_keys=True)
                rev = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
                if (doc_id, rev, True) not in seen_revisions:
                    new_rows.append(
                        {
                            "doc_id": doc_id,
                            "revision": rev,
                            "doc_json": canonical,
                            "active": True,
                            "ingested_at": now,
                        }
                    )

            # Tombstone docs removed from JSON
            for removed_id in sorted(latest_active_ids - current_ids):
                new_rows.append(
                    {
                        "doc_id": removed_id,
                        "revision": "deleted",
                        "doc_json": "",
                        "active": False,
                        "ingested_at": now,
                    }
                )

            if not new_rows:
                self.emit_lineage("docs_bronze", "COMPLETE", run_id, outputs=[("bronze/documents", 0)])
                return {"changed": False, "rows": 0}

            tbl = pa.Table.from_pylist(new_rows, schema=BRONZE_DOCS_SCHEMA)
            self.store.write_delta("bronze/documents", tbl, mode="append")
            self.emit_lineage("docs_bronze", "COMPLETE", run_id, outputs=[("bronze/documents", len(new_rows))])
            return {"changed": True, "rows": len(new_rows)}
        except Exception as exc:
            self.emit_lineage("docs_bronze", "FAIL", run_id, error_message=str(exc))
            raise

    def step_docs_silver(self, run_id: str) -> dict[str, Any]:
        self.emit_lineage("docs_silver", "START", run_id, inputs=["bronze/documents"])
        try:
            bdocs = self.store.read_arrow("bronze/documents")
            if bdocs is None:
                bdocs = pa.Table.from_pylist([], schema=BRONZE_DOCS_SCHEMA)
            con = duckdb.connect(":memory:")
            con.register("bdocs", bdocs)
            rows = con.execute(
                """
                WITH ranked AS (
                    SELECT doc_id, revision, doc_json, active,
                           ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_at DESC) AS rn
                    FROM bdocs
                )
                SELECT doc_id, revision, doc_json FROM ranked
                WHERE rn = 1 AND active = TRUE AND doc_json != ''
                ORDER BY doc_id
                """
            ).fetchall()
            con.close()

            parsed: list[dict[str, Any]] = []
            for _, rev, doc_json in rows:
                d = json.loads(doc_json)
                parsed.append(
                    {
                        "id": str(d.get("id", "")),
                        "title": str(d.get("title", "")),
                        "category": str(d.get("category", "")),
                        "min_role": str(d.get("min_role", "")),
                        "content": str(d.get("content", "")),
                        "revision": str(rev),
                    }
                )
            out_tbl = pa.Table.from_pylist(parsed, schema=SILVER_DOCS_SCHEMA)
            self.store.write_delta("silver/documents", out_tbl, mode="overwrite")
            self.emit_lineage("docs_silver", "COMPLETE", run_id, outputs=[("silver/documents", len(parsed))])
            return {"changed": True, "rows": len(parsed)}
        except Exception as exc:
            self.emit_lineage("docs_silver", "FAIL", run_id, error_message=str(exc))
            raise

    def step_docs_contract(self, run_id: str) -> dict[str, Any]:
        self.emit_lineage("docs_contract", "START", run_id, inputs=["silver/documents"])
        try:
            tbl = self.store.read_arrow("silver/documents")
            if tbl is None:
                tbl = pa.Table.from_pylist([], schema=SILVER_DOCS_SCHEMA)
            docs = tbl.to_pylist()
            failed: list[dict[str, Any]] = []

            if len(docs) == 0:
                failed.append({"dataset": "silver_documents", "name": "non_empty", "violations": 1})

            seen_ids: set[str] = set()
            dup_count = 0
            bad_id = 0
            empty_fields = 0
            bad_role = 0
            bad_cat = 0
            for d in docs:
                did = d.get("id", "")
                if did in seen_ids:
                    dup_count += 1
                seen_ids.add(did)
                if not DOC_ID_RE.match(did):
                    bad_id += 1
                if not str(d.get("title", "")).strip() or not str(d.get("content", "")).strip():
                    empty_fields += 1
                if d.get("min_role") not in VALID_DOC_ROLES:
                    bad_role += 1
                if d.get("category") not in VALID_DOC_CATEGORIES:
                    bad_cat += 1

            for name, v in [
                ("unique_doc_id", dup_count),
                ("valid_doc_id_format", bad_id),
                ("non_empty_title_content", empty_fields),
                ("valid_min_role", bad_role),
                ("valid_category", bad_cat),
            ]:
                if v > 0:
                    failed.append({"dataset": "silver_documents", "name": name, "violations": v})

            ts_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            report_path = self.store.put_json(
                f"contracts/{ts_slug}_docs_contract_{run_id}.json",
                {"run_id": run_id, "ok": len(failed) == 0, "failed": failed, "doc_count": len(docs)},
            )
            if failed:
                self.store.put_json(
                    f"quarantine/{ts_slug}_docs_contract_{run_id}.json",
                    {"step": "docs_contract", "run_id": run_id, "failed": failed},
                )
                self.emit_lineage("docs_contract", "FAIL", run_id, error_message="docs contract violation")
                raise ContractViolationError("Document contract violation", failed=failed, report_path=report_path)

            self.emit_lineage("docs_contract", "COMPLETE", run_id, outputs=[("contracts/docs_report", 6)])
            return {"ok": True, "changed": True, "checks": 6, "docs": len(docs)}
        except ContractViolationError:
            raise
        except Exception as exc:
            self.emit_lineage("docs_contract", "FAIL", run_id, error_message=str(exc))
            raise

    def step_docs_embed(
        self,
        run_id: str,
        embed_fn: Callable[[list[str]], list[list[float]]],
        qdrant_sync_fn: Callable[[list[dict[str, Any]], list[list[float]]], dict[str, int]],
        batch_size: int = 16,
    ) -> dict[str, Any]:
        self.emit_lineage("docs_embed", "START", run_id, inputs=["silver/documents"])
        try:
            tbl = self.store.read_arrow("silver/documents")
            if tbl is None:
                tbl = pa.Table.from_pylist([], schema=SILVER_DOCS_SCHEMA)
            docs = tbl.to_pylist()
            all_vectors: list[list[float]] = []

            for i in range(0, len(docs), batch_size):
                batch = docs[i : i + batch_size]
                texts = [f"{d['title']}\n\n{d['content']}" for d in batch]
                vecs = embed_fn(texts)
                if len(vecs) != len(batch):
                    raise ValueError(f"Embedding count mismatch: expected {len(batch)}, got {len(vecs)}")
                for v in vecs:
                    if len(v) != EMBEDDING_DIM:
                        raise ValueError(f"Expected {EMBEDDING_DIM}-dim vector, got {len(v)}")
                all_vectors.extend(vecs)

            sync_stats = qdrant_sync_fn(docs, all_vectors)
            self.emit_lineage(
                "docs_embed",
                "COMPLETE",
                run_id,
                inputs=["silver/documents"],
                outputs=[("qdrant/docs", len(docs))],
            )
            return {"changed": True, "embedded": len(docs), **sync_stats}
        except Exception as exc:
            self.emit_lineage("docs_embed", "FAIL", run_id, error_message=str(exc))
            raise

    # -------------------- READ APIS --------------------

    def get_publication(self) -> dict[str, Any]:
        manifest = self.store.get_json("manifests/latest.json")
        if not manifest:
            return {"gold_version": 0, "published_at": None, "cdc_delay_seconds": 0.0, "account_count": 0}
        return manifest

    def get_account_fact(self, account_id: str) -> dict[str, Any] | None:
        manifest = self.get_publication()
        gold_version = int(manifest.get("gold_version", 0))
        if gold_version <= 0:
            return None
        delta_ver = manifest.get("account_facts_delta_version")
        tbl = self.store.read_arrow("gold/account_facts", version=delta_ver)
        if tbl is None:
            return None
        con = duckdb.connect(":memory:")
        con.register("facts", tbl)
        row = con.execute("SELECT * FROM facts WHERE account_id = ?", [account_id]).fetchone()
        cols = [d[0] for d in con.description] if con.description else []
        con.close()
        if row is None:
            return None
        out = dict(zip(cols, row))
        out["gold_version"] = gold_version
        out["confirmed_statuses"] = manifest.get("confirmed_statuses", list(self.confirmed_statuses))
        return out

    def get_region_summary(self) -> dict[str, Any]:
        manifest = self.get_publication()
        gold_version = int(manifest.get("gold_version", 0))
        if gold_version <= 0:
            return {"gold_version": 0, "rows": []}
        delta_ver = manifest.get("region_summary_delta_version")
        tbl = self.store.read_arrow("gold/region_summary", version=delta_ver)
        rows = tbl.to_pylist() if tbl is not None else []
        return {
            "gold_version": gold_version,
            "confirmed_statuses": manifest.get("confirmed_statuses", list(self.confirmed_statuses)),
            "rows": rows,
        }

    def get_tables_info(self) -> dict[str, Any]:
        table_names = [
            "bronze/cdc",
            "silver/accounts",
            "silver/orders",
            "silver/credit_requests",
            "bronze/documents",
            "silver/documents",
            "gold/account_facts",
            "gold/region_summary",
        ]
        info: dict[str, Any] = {}
        for name in table_names:
            try:
                dt = self.store.open_table(name)
                tbl = dt.to_pyarrow_table()
                info[name] = {"version": dt.version() + 1, "rows": tbl.num_rows}
            except Exception:
                info[name] = {"version": 0, "rows": 0}
        return info

    def get_lineage_events(self, limit: int = 20) -> list[dict[str, Any]]:
        keys = self.store.list_keys("lineage/")
        latest_keys = list(reversed(keys))[: max(1, min(limit, 200))]
        events: list[dict[str, Any]] = []
        for k in latest_keys:
            ev = self.store.get_json(k)
            if ev is not None:
                events.append(ev)
        return events
