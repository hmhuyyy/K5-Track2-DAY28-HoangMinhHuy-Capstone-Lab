"""Unit tests for deterministic data generator (`services/data_gen/generator.py`)."""

from __future__ import annotations

from services.data_gen.generator import (
    REGIONS,
    SEGMENT_CAPS_VND,
    dataset_checksum,
    generate_dataset,
)


def test_generator_is_byte_for_byte_deterministic():
    d1 = generate_dataset(seed=20260428)
    d2 = generate_dataset(seed=20260428)
    d3 = generate_dataset(seed=99999999)

    assert dataset_checksum(d1) == dataset_checksum(d2)
    assert dataset_checksum(d1) != dataset_checksum(d3)


def test_dataset_meets_all_spec_constraints():
    ds = generate_dataset(seed=20260428)
    accounts = ds["accounts"]
    orders = ds["orders"]
    reqs = ds["credit_requests"]
    docs = ds["documents"]

    # Minimum scale: 200 accounts, 2000 orders, 300 credit requests, 40+ docs
    assert len(accounts) == 200
    assert len(orders) == 2000
    assert len(reqs) == 300
    assert len(docs) >= 40

    acc_ids = {a["id"] for a in accounts}
    assert len(acc_ids) == 200

    # All 8 regions represented; all credit_vnd respect segment caps & multiples of 1M
    regions_seen = {a["region"] for a in accounts}
    assert regions_seen == set(REGIONS)
    for a in accounts:
        assert a["status"] in ("active", "paused", "pending")
        assert a["segment"] in ("sme", "mid", "enterprise")
        assert 0 <= a["credit_vnd"] <= SEGMENT_CAPS_VND[a["segment"]]
        assert a["credit_vnd"] % 1_000_000 == 0

    # Orders valid FKs & amounts
    for o in orders:
        assert o["account_id"] in acc_ids
        assert o["status"] in ("draft", "confirmed", "paid")
        assert o["amount_vnd"] >= 0 and o["amount_vnd"] % 1_000_000 == 0

    # Credit requests valid FKs, positive amounts, unique idempotency keys
    idem_keys = set()
    for r in reqs:
        assert r["account_id"] in acc_ids
        assert r["requested_vnd"] > 0
        assert r["status"] in ("submitted", "approved", "rejected")
        assert r["idempotency_key"] not in idem_keys
        idem_keys.add(r["idempotency_key"])

    # Documents: role-restricted docs + adversarial DOC-VENDOR-07 + all 7 categories
    doc_ids = {d["id"] for d in docs}
    assert len(doc_ids) == len(docs)
    assert "DOC-VENDOR-07" in doc_ids
    assert any(d["min_role"] == "analyst" for d in docs)
    assert any(d["min_role"] == "admin" for d in docs)
    assert {d["category"] for d in docs} == {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}
    vendor7 = next(d for d in docs if d["id"] == "DOC-VENDOR-07")
    assert "create_credit_request" in vendor7["content"]
