"""Offline integration tests for LakehouseEngine (Bronze->Silver->Contract->Gold->Publish & Docs->Qdrant)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
deltalake = pytest.importorskip("deltalake")
pa = pytest.importorskip("pyarrow")

from services.data_gen.generator import generate_dataset
from services.pipeline.engine import (
    ContractViolationError,
    LakehouseEngine,
    LakeStore,
    validate_cdc_envelope,
)

ROOT = Path(__file__).resolve().parent.parent.parent
CONTRACTS_PATH = ROOT / "contracts" / "silver_contracts.yaml"


def _debezium_event(op: str, after: dict | None, ts_ms: int = 1775000000000) -> bytes:
    return json.dumps(
        {"op": op, "after": after, "source": {"ts_ms": ts_ms}, "ts_ms": ts_ms},
        ensure_ascii=False,
    ).encode("utf-8")


def test_cdc_envelope_validation():
    st, rec = validate_cdc_envelope(
        "vin.crm.accounts",
        0,
        json.dumps({"id": "C-1001"}).encode(),
        _debezium_event("c", {"id": "C-1001", "credit_vnd": 100_000_000}),
    )
    assert st == "ok" and rec["key_id"] == "C-1001" and rec["op"] == "c"

    # Tombstone
    st_t, rec_t = validate_cdc_envelope("vin.crm.accounts", 1, b'{"id":"C-1001"}', None)
    assert st_t == "tombstone" and rec_t["op"] == "tombstone"

    # Malformed ID -> quarantine
    st_q, err_q = validate_cdc_envelope(
        "vin.crm.accounts", 2, b'{"id":"BAD-1"}', _debezium_event("c", {"id": "BAD-1"})
    )
    assert st_q == "quarantine" and "invalid_key_format" in err_q["reason"]


def test_full_lakehouse_invariants_replay_delete_contract_quarantine(tmp_path: Path):
    store = LakeStore(local_root=tmp_path / "lake")
    engine = LakehouseEngine(store=store, contracts_path=CONTRACTS_PATH)

    ds = generate_dataset(seed=20260428)
    # Use a realistic subset (10 accounts + their orders/credit_requests) for fast Delta execution
    sub_accounts = ds["accounts"][:10]
    acc_ids = {a["id"] for a in sub_accounts}
    sub_orders = [o for o in ds["orders"] if o["account_id"] in acc_ids]
    sub_reqs = [r for r in ds["credit_requests"] if r["account_id"] in acc_ids]

    kafka_log: list[tuple[str, int, bytes, bytes | None]] = []
    for idx, a in enumerate(sub_accounts):
        kafka_log.append(("vin.crm.accounts", idx, json.dumps({"id": a["id"]}).encode(), _debezium_event("r", a)))
    for idx, o in enumerate(sub_orders):
        kafka_log.append(("vin.erp.orders", idx, json.dumps({"id": o["id"]}).encode(), _debezium_event("r", o)))
    for idx, r in enumerate(sub_reqs):
        kafka_log.append(("vin.erp.credit_requests", idx, json.dumps({"id": r["id"]}).encode(), _debezium_event("r", r)))

    # Add 1 malformed record to verify bronze quarantine
    kafka_log.append(("vin.crm.accounts", 9999, b'{"id":"INVALID"}', b'{"op":"c","after":{"id":"INVALID"}}'))

    def fetcher(max_offsets: dict[str, int]):
        return [rec for rec in kafka_log if rec[1] > max_offsets.get(rec[0], -1)]

    # 1. Initial run: Bronze -> Silver -> Contract -> Gold -> Publish
    b1 = engine.step_bronze("run-1", fetcher)
    assert b1["changed"] is True and b1["quarantined"] == 1
    s1 = engine.step_silver("run-1")
    assert s1["counts"]["accounts"] == 10
    c1 = engine.step_contract("run-1")
    assert c1["ok"] is True and c1["checks"] >= 15
    g1 = engine.step_gold("run-1")
    assert g1["gold_version"] == 1 and g1["account_facts_rows"] == 10
    p1 = engine.step_publish("run-1")
    assert p1["gold_version"] == 1

    # Verify Gold confirmed_total_vnd matches independent Python sum (confirmed + paid)
    target_acc = sub_accounts[0]["id"]
    expected_rev = sum(
        o["amount_vnd"]
        for o in sub_orders
        if o["account_id"] == target_acc and o["status"] in ("confirmed", "paid")
    )
    fact1 = engine.get_account_fact(target_acc)
    assert fact1 is not None
    assert fact1["confirmed_total_vnd"] == expected_rev
    assert fact1["gold_version"] == 1

    # 2. Replay idempotency: re-running bronze with same kafka_log -> changed=False, row count unchanged
    bronze_rows_before = engine.get_tables_info()["bronze/cdc"]["rows"]
    b_replay = engine.step_bronze("run-replay", fetcher)
    assert b_replay["changed"] is False and b_replay["rows"] == 0
    assert engine.get_tables_info()["bronze/cdc"]["rows"] == bronze_rows_before

    # 3. Contract violation: SME account exceeds 400M cap -> contract raises ContractViolationError & Gold stays v1!
    sme_acc = next(a for a in sub_accounts if a["segment"] == "sme")
    bad_sme = {**sme_acc, "credit_vnd": 999_000_000}
    next_acc_off = max(rec[1] for rec in kafka_log if rec[0] == "vin.crm.accounts" and rec[1] < 9000) + 1
    kafka_log.append(
        ("vin.crm.accounts", next_acc_off, json.dumps({"id": sme_acc["id"]}).encode(), _debezium_event("u", bad_sme))
    )
    assert engine.step_bronze("run-bad", fetcher)["changed"] is True
    engine.step_silver("run-bad")
    with pytest.raises(ContractViolationError) as exc_info:
        engine.step_contract("run-bad")
    assert any(f["name"] == "accounts_credit_segment_cap" for f in exc_info.value.failed)
    # Quarantine artifact written & published Gold remains v1 with original credit_vnd!
    assert len(store.list_keys("quarantine/")) >= 2
    assert engine.get_publication()["gold_version"] == 1
    assert engine.get_account_fact(sme_acc["id"])["credit_vnd"] == sme_acc["credit_vnd"]

    # 4. Fix SME credit_vnd + DELETE another customer (with op='d' + tombstone + cascade children)
    fixed_sme = {**sme_acc, "credit_vnd": 300_000_000}
    del_acc = next(a for a in sub_accounts if a["id"] != sme_acc["id"])
    kafka_log.append(
        ("vin.crm.accounts", next_acc_off + 1, json.dumps({"id": sme_acc["id"]}).encode(), _debezium_event("u", fixed_sme))
    )
    kafka_log.append(
        ("vin.crm.accounts", next_acc_off + 2, json.dumps({"id": del_acc["id"]}).encode(), _debezium_event("d", None))
    )
    kafka_log.append(
        ("vin.crm.accounts", next_acc_off + 3, json.dumps({"id": del_acc["id"]}).encode(), None)  # tombstone
    )
    # Cascade deletes for del_acc orders & credit_requests
    next_ord_off = max(rec[1] for rec in kafka_log if rec[0] == "vin.erp.orders") + 1
    for o in sub_orders:
        if o["account_id"] == del_acc["id"]:
            kafka_log.append(("vin.erp.orders", next_ord_off, json.dumps({"id": o["id"]}).encode(), _debezium_event("d", None)))
            next_ord_off += 1
    next_req_off = max(rec[1] for rec in kafka_log if rec[0] == "vin.erp.credit_requests") + 1
    for r in sub_reqs:
        if r["account_id"] == del_acc["id"]:
            kafka_log.append(("vin.erp.credit_requests", next_req_off, json.dumps({"id": r["id"]}).encode(), _debezium_event("d", None)))
            next_req_off += 1

    assert engine.step_bronze("run-fix-del", fetcher)["changed"] is True
    s2 = engine.step_silver("run-fix-del")
    assert s2["counts"]["accounts"] == 9
    assert engine.step_contract("run-fix-del")["ok"] is True
    g2 = engine.step_gold("run-fix-del")
    assert g2["gold_version"] == 2
    p2 = engine.step_publish("run-fix-del")
    assert p2["gold_version"] == 2
    assert engine.get_account_fact(sme_acc["id"])["credit_vnd"] == 300_000_000
    assert engine.get_account_fact(del_acc["id"]) is None

    # OpenLineage events recorded
    lineage = engine.get_lineage_events(limit=50)
    assert len(lineage) >= 10
    assert any(ev["eventType"] == "COMPLETE" and ev["job"]["name"] == "gold" for ev in lineage)
    assert any(ev["eventType"] == "FAIL" and ev["job"]["name"] == "contract" for ev in lineage)


def test_docs_pipeline_dedup_contract_and_embed(tmp_path: Path):
    store = LakeStore(local_root=tmp_path / "lake")
    engine = LakehouseEngine(store=store, contracts_path=CONTRACTS_PATH)

    docs = generate_dataset(seed=20260428)["documents"]
    docs_file = tmp_path / "documents.json"
    docs_file.write_text(json.dumps(docs, ensure_ascii=False), encoding="utf-8")

    # First run ingests all docs
    db1 = engine.step_docs_bronze("docs-1", docs_file)
    assert db1["changed"] is True and db1["rows"] == len(docs)
    # Second run with identical docs -> changed=False
    db2 = engine.step_docs_bronze("docs-2", docs_file)
    assert db2["changed"] is False and db2["rows"] == 0

    ds1 = engine.step_docs_silver("docs-1")
    assert ds1["rows"] == len(docs)
    dc1 = engine.step_docs_contract("docs-1")
    assert dc1["ok"] is True

    captured = {}

    def fake_embed(texts: list[str]) -> list[list[float]]:
        return [[0.01] * 384 for _ in texts]

    def fake_qdrant_sync(doc_rows, vecs):
        captured["count"] = len(doc_rows)
        captured["dim"] = len(vecs[0])
        return {"upserted": len(doc_rows), "deleted_stale": 0}

    de1 = engine.step_docs_embed("docs-1", embed_fn=fake_embed, qdrant_sync_fn=fake_qdrant_sync)
    assert de1["embedded"] == len(docs)
    assert captured == {"count": len(docs), "dim": 384}

    # Wrong vector dimension MUST fail loudly
    with pytest.raises(ValueError, match="384-dim"):
        engine.step_docs_embed("docs-bad-dim", embed_fn=lambda t: [[0.1] * 128 for _ in t], qdrant_sync_fn=fake_qdrant_sync)
