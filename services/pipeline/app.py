"""FastAPI HTTP wrapper for the Medallion Lakehouse & RAG Docs Pipeline (`:28116`)."""

from __future__ import annotations

import hmac
import logging
import os
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import psycopg
from confluent_kafka import Consumer, TopicPartition
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, PayloadSchemaType, PointStruct, VectorParams

from services.pipeline.engine import (
    CDC_TOPICS,
    EMBEDDING_DIM,
    ContractViolationError,
    LakehouseEngine,
    LakeStore,
    doc_point_id,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [pipeline] %(levelname)s %(message)s")
log = logging.getLogger("pipeline")

PIPELINE_TOKEN = os.environ.get("PIPELINE_TOKEN", "")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "")
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "lake")
INGEST_DATABASE_URL = os.environ.get("INGEST_DATABASE_URL", "")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ.get("QDRANT_API_KEY", "")
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_EMBED_KEY = os.environ.get("LITELLM_EMBED_KEY", "")
CONTRACTS_PATH = Path(os.environ.get("CONTRACTS_PATH", "/app/contracts/silver_contracts.yaml"))
DOCS_JSON_PATH = Path(os.environ.get("DOCS_JSON_PATH", "/app/data/generated/documents.json"))
CONFIRMED_STATUSES = tuple(
    s.strip() for s in os.environ.get("CONFIRMED_STATUSES", "confirmed,paid").split(",") if s.strip()
)

# Prometheus metrics (exact required names from docs/API-SPEC.md)
STEPS_TOTAL = Counter(
    "day28_pipeline_steps_total",
    "Total pipeline step executions by step and outcome",
    ["step", "outcome"],
)
CONTRACT_FAILURES_TOTAL = Counter(
    "day28_pipeline_contract_failures_total",
    "Total data contract or envelope validation failures",
    ["step"],
)
GOLD_VERSION_GAUGE = Gauge(
    "day28_pipeline_gold_version",
    "Currently published Gold version",
)
PUBLISHED_SECONDS_GAUGE = Gauge(
    "day28_pipeline_published_seconds",
    "Unix timestamp of the latest Gold publish",
)
CDC_DELAY_GAUGE = Gauge(
    "day28_pipeline_cdc_delay_seconds",
    "CDC delay in seconds at latest Gold publish",
)

store = LakeStore(
    bucket=LAKE_BUCKET,
    endpoint_url=MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
)
engine = LakehouseEngine(
    store=store,
    contracts_path=CONTRACTS_PATH,
    confirmed_statuses=CONFIRMED_STATUSES,
)

app = FastAPI(title="Day 28 Lakehouse & Docs Pipeline", version="1.0.0")


class StepRequest(BaseModel):
    airflow_run_id: str | None = None


def verify_pipeline_token(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.removeprefix("Bearer ").strip()
    if not PIPELINE_TOKEN or not hmac.compare_digest(token, PIPELINE_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid pipeline token")


def _fetch_kafka_records(max_offsets: dict[str, int], max_messages: int = 10000, poll_seconds: float = 4.0):
    """Consume Kafka CDC records strictly after `max_offsets` per topic up to high watermark."""
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": f"day28-bronze-reader-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 10000,
        }
    )
    records: list[tuple[str, int, Any, Any]] = []
    try:
        meta = consumer.list_topics(timeout=10.0)
        assignments: list[TopicPartition] = []
        high_watermarks: dict[tuple[str, int], int] = {}

        for topic in CDC_TOPICS:
            if topic not in meta.topics:
                continue
            for pid in meta.topics[topic].partitions:
                tp = TopicPartition(topic, pid)
                low, high = consumer.get_watermark_offsets(tp, timeout=5.0)
                start_offset = max(low, max_offsets.get(topic, -1) + 1)
                if start_offset < high:
                    assignments.append(TopicPartition(topic, pid, start_offset))
                    high_watermarks[(topic, pid)] = high

        if not assignments:
            return records

        consumer.assign(assignments)
        deadline = time.time() + poll_seconds
        done_partitions: set[tuple[str, int]] = set()

        while time.time() < deadline and len(records) < max_messages and len(done_partitions) < len(high_watermarks):
            msg = consumer.poll(timeout=0.5)
            if msg is None:
                continue
            if msg.error():
                log.warning("Kafka consumer error: %s", msg.error())
                continue
            t, p, off = msg.topic(), msg.partition(), msg.offset()
            records.append((t, off, msg.key(), msg.value()))
            if off + 1 >= high_watermarks.get((t, p), 0):
                done_partitions.add((t, p))
    finally:
        consumer.close()
    return records


def _upsert_serving_account_features(facts_rows: list[dict[str, Any]], gold_version: int) -> None:
    """Upsert serving.account_features and purge deleted accounts in a single Postgres transaction."""
    with psycopg.connect(INGEST_DATABASE_URL, autocommit=False) as conn:
        with conn.cursor() as cur:
            current_ids = [r["account_id"] for r in facts_rows]
            if current_ids:
                cur.execute(
                    "DELETE FROM serving.account_features WHERE NOT (account_id = ANY(%s))",
                    (current_ids,),
                )
            else:
                cur.execute("DELETE FROM serving.account_features")

            if facts_rows:
                cur.executemany(
                    """
                    INSERT INTO serving.account_features (
                        account_id, display_name, region, segment, status, credit_vnd,
                        confirmed_order_count, confirmed_total_vnd, open_credit_request_count,
                        gold_version, published_at
                    ) VALUES (
                        %(account_id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s, %(credit_vnd)s,
                        %(confirmed_order_count)s, %(confirmed_total_vnd)s, %(open_credit_request_count)s,
                        %(gold_version)s, NOW()
                    )
                    ON CONFLICT (account_id) DO UPDATE SET
                        display_name = EXCLUDED.display_name,
                        region = EXCLUDED.region,
                        segment = EXCLUDED.segment,
                        status = EXCLUDED.status,
                        credit_vnd = EXCLUDED.credit_vnd,
                        confirmed_order_count = EXCLUDED.confirmed_order_count,
                        confirmed_total_vnd = EXCLUDED.confirmed_total_vnd,
                        open_credit_request_count = EXCLUDED.open_credit_request_count,
                        gold_version = EXCLUDED.gold_version,
                        published_at = NOW()
                    """,
                    [{**r, "gold_version": gold_version} for r in facts_rows],
                )
        conn.commit()


def _embed_via_litellm(texts: list[str]) -> list[list[float]]:
    headers = {"Authorization": f"Bearer {LITELLM_EMBED_KEY}", "Content-Type": "application/json"}
    resp = httpx.post(
        f"{LITELLM_URL.rstrip('/')}/v1/embeddings",
        headers=headers,
        json={"model": "embed", "input": texts},
        timeout=60.0,
    )
    resp.raise_for_status()
    data = resp.json().get("data", [])
    data_sorted = sorted(data, key=lambda item: item.get("index", 0))
    return [item["embedding"] for item in data_sorted]


def _sync_qdrant_docs(docs: list[dict[str, Any]], vectors: list[list[float]]) -> dict[str, int]:
    client = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY, timeout=30.0)
    collection = "docs"
    existing_collections = {c.name for c in client.get_collections().collections}
    if collection not in existing_collections:
        client.create_collection(
            collection_name=collection,
            vectors_config=VectorParams(size=EMBEDDING_DIM, distance=Distance.COSINE),
        )
        for field in ("doc_id", "category", "min_role"):
            client.create_payload_index(
                collection_name=collection,
                field_name=field,
                field_schema=PayloadSchemaType.KEYWORD,
            )

    points: list[PointStruct] = []
    valid_point_ids: set[int] = set()
    for doc, vec in zip(docs, vectors):
        pid = doc_point_id(doc["id"])
        valid_point_ids.add(pid)
        points.append(
            PointStruct(
                id=pid,
                vector=vec,
                payload={
                    "doc_id": doc["id"],
                    "id": doc["id"],
                    "title": doc["title"],
                    "category": doc["category"],
                    "min_role": doc["min_role"],
                    "content": doc["content"],
                    "revision": doc.get("revision", ""),
                },
            )
        )

    if points:
        client.upsert(collection_name=collection, points=points, wait=True)

    # Delete stale points no longer in silver/documents
    stale_ids: list[int] = []
    offset = None
    while True:
        batch_pts, next_offset = client.scroll(
            collection_name=collection,
            limit=256,
            offset=offset,
            with_payload=False,
            with_vectors=False,
        )
        for pt in batch_pts:
            if pt.id not in valid_point_ids:
                stale_ids.append(pt.id)
        if next_offset is None:
            break
        offset = next_offset

    if stale_ids:
        client.delete(collection_name=collection, points_selector=stale_ids, wait=True)

    return {"upserted": len(points), "deleted_stale": len(stale_ids)}


@app.on_event("startup")
def _restore_metrics_from_manifest() -> None:
    try:
        pub = engine.get_publication()
        if pub.get("gold_version"):
            GOLD_VERSION_GAUGE.set(float(pub["gold_version"]))
        if pub.get("published_epoch"):
            PUBLISHED_SECONDS_GAUGE.set(float(pub["published_epoch"]))
        if pub.get("cdc_delay_seconds") is not None:
            CDC_DELAY_GAUGE.set(float(pub["cdc_delay_seconds"]))
    except Exception as exc:
        log.info("Startup manifest not yet present: %s", exc)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/steps/{step_name}", dependencies=[Depends(verify_pipeline_token)])
def run_step(step_name: str, body: StepRequest | None = None) -> dict[str, Any]:
    run_id = (body.airflow_run_id if body and body.airflow_run_id else None) or f"manual-{uuid.uuid4().hex[:10]}"
    try:
        if step_name == "bronze":
            res = engine.step_bronze(run_id, _fetch_kafka_records)
            if res.get("quarantined", 0) > 0:
                CONTRACT_FAILURES_TOTAL.labels(step="bronze").inc(res["quarantined"])
        elif step_name == "silver":
            res = engine.step_silver(run_id)
        elif step_name == "contract":
            res = engine.step_contract(run_id)
        elif step_name == "gold":
            res = engine.step_gold(run_id)
        elif step_name == "publish":
            res = engine.step_publish(run_id, pg_upsert_fn=_upsert_serving_account_features)
            GOLD_VERSION_GAUGE.set(float(res["gold_version"]))
            PUBLISHED_SECONDS_GAUGE.set(float(res["published_epoch"]))
            CDC_DELAY_GAUGE.set(float(res["cdc_delay_seconds"]))
        elif step_name == "docs_bronze":
            res = engine.step_docs_bronze(run_id, DOCS_JSON_PATH)
        elif step_name == "docs_silver":
            res = engine.step_docs_silver(run_id)
        elif step_name == "docs_contract":
            res = engine.step_docs_contract(run_id)
        elif step_name == "docs_embed":
            res = engine.step_docs_embed(
                run_id,
                embed_fn=_embed_via_litellm,
                qdrant_sync_fn=_sync_qdrant_docs,
                batch_size=16,
            )
        else:
            raise HTTPException(status_code=404, detail=f"Unknown step: {step_name}")

        STEPS_TOTAL.labels(step=step_name, outcome="ok").inc()
        return res
    except ContractViolationError as exc:
        STEPS_TOTAL.labels(step=step_name, outcome="failed").inc()
        CONTRACT_FAILURES_TOTAL.labels(step=step_name).inc()
        raise HTTPException(
            status_code=422,
            detail={"ok": False, "message": exc.message, "failed": exc.failed, "report_path": exc.report_path},
        )
    except HTTPException:
        raise
    except Exception as exc:
        log.exception("Step %s failed", step_name)
        STEPS_TOTAL.labels(step=step_name, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/publication", dependencies=[Depends(verify_pipeline_token)])
def get_publication() -> dict[str, Any]:
    return engine.get_publication()


@app.get("/facts/{account_id}", dependencies=[Depends(verify_pipeline_token)])
def get_facts(account_id: str) -> dict[str, Any]:
    row = engine.get_account_fact(account_id)
    if row is None:
        raise HTTPException(status_code=404, detail=f"Account {account_id} not found in published Gold")
    return row


@app.get("/gold/region_summary", dependencies=[Depends(verify_pipeline_token)])
def get_region_summary() -> dict[str, Any]:
    return engine.get_region_summary()


@app.get("/tables", dependencies=[Depends(verify_pipeline_token)])
def get_tables() -> dict[str, Any]:
    return engine.get_tables_info()


@app.get("/lineage/events", dependencies=[Depends(verify_pipeline_token)])
def get_lineage(limit: int = 20) -> dict[str, Any]:
    return {"events": engine.get_lineage_events(limit=limit)}
