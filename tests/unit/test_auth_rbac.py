"""Unit tests for JWT HS256 auth, two-layer RBAC matrix, tracing, and secret redaction."""

from __future__ import annotations

import base64
import json
import time

import pytest

from services.shared.auth import (
    TOOL_ROLES,
    AuthError,
    ForbiddenError,
    allowed_doc_roles,
    derive_credit_request_id,
    extract_bearer_token,
    is_tool_allowed,
    issue_token,
    normalize_tool_name,
    require_tool_permission,
    validate_credit_request_args,
    verify_token,
)
from services.shared.mcp_helpers import authorize_mcp_tool
from services.shared.tracing import make_traceparent, redact_secrets

SECRET = "unit-test-jwt-secret-must-be-long-enough-32bytes!"


def test_jwt_issue_and_verify_valid():
    tok = issue_token("analyst", "analyst", SECRET, ttl_seconds=600)
    claims = verify_token(tok, SECRET)
    assert claims["sub"] == "analyst"
    assert claims["role"] == "analyst"
    assert claims["iss"] == "vin-day28"
    assert claims["exp"] > int(time.time())


def test_jwt_rejects_alg_none():
    header = base64.urlsafe_b64encode(json.dumps({"alg": "none", "typ": "JWT"}).encode()).decode().rstrip("=")
    payload = base64.urlsafe_b64encode(
        json.dumps({"iss": "vin-day28", "sub": "admin", "role": "admin", "exp": int(time.time()) + 3600}).encode()
    ).decode().rstrip("=")
    forged = f"{header}.{payload}."
    with pytest.raises(AuthError):
        verify_token(forged, SECRET)


def test_jwt_rejects_wrong_secret_and_expired():
    tok = issue_token("viewer", "viewer", SECRET, ttl_seconds=600)
    with pytest.raises(AuthError):
        verify_token(tok, "wrong-secret-00000000000000000000000000000000")

    expired = issue_token("viewer", "viewer", SECRET, ttl_seconds=-10)
    with pytest.raises(AuthError):
        verify_token(expired, SECRET)


def test_rbac_matrix_exact_spec():
    # Viewer: denied ERP, actions, A2A; allowed CRM, Gold, lineage, docs, python, describe
    assert is_tool_allowed("describe_dataset", "viewer") is True
    assert is_tool_allowed("read_crm", "viewer") is True
    assert is_tool_allowed("read_erp", "viewer") is False
    assert is_tool_allowed("query_gold", "viewer") is True
    assert is_tool_allowed("get_lineage", "viewer") is True
    assert is_tool_allowed("search_documents", "viewer") is True
    assert is_tool_allowed("get_document", "viewer") is True
    assert is_tool_allowed("create_credit_request", "viewer") is False
    assert is_tool_allowed("run_python", "viewer") is True
    assert is_tool_allowed("ask_research_agent", "viewer") is False

    # Analyst & admin: allowed everything
    for role in ("analyst", "admin"):
        for tool in TOOL_ROLES:
            assert is_tool_allowed(tool, role) is True

    # Research: only describe_dataset, search_documents, get_document
    assert is_tool_allowed("describe_dataset", "research") is True
    assert is_tool_allowed("search_documents", "research") is True
    assert is_tool_allowed("get_document", "research") is True
    for forbidden in ("read_crm", "read_erp", "query_gold", "get_lineage", "create_credit_request", "run_python", "ask_research_agent"):
        assert is_tool_allowed(forbidden, "research") is False


def test_mcp_layer2_authorization_enforces_jwt():
    viewer_tok = issue_token("viewer", "viewer", SECRET)
    analyst_tok = issue_token("analyst", "analyst", SECRET)

    # Viewer allowed on read_crm, denied on read_erp and create_credit_request
    claims = authorize_mcp_tool("read_crm", SECRET, auth_header_override=f"Bearer {viewer_tok}")
    assert claims["role"] == "viewer"

    with pytest.raises(PermissionError, match="FORBIDDEN"):
        authorize_mcp_tool("read_erp", SECRET, auth_header_override=f"Bearer {viewer_tok}")

    with pytest.raises(PermissionError, match="FORBIDDEN"):
        authorize_mcp_tool("create_credit_request", SECRET, auth_header_override=f"Bearer {viewer_tok}")

    # Missing header rejected
    with pytest.raises(PermissionError, match="UNAUTHORIZED"):
        authorize_mcp_tool("read_crm", SECRET, auth_header_override="")

    # Analyst succeeds on read_erp
    claims_a = authorize_mcp_tool("read_erp", SECRET, auth_header_override=f"Bearer {analyst_tok}")
    assert claims_a["role"] == "analyst"


def test_doc_role_hierarchy_and_helpers():
    assert allowed_doc_roles("viewer") == ["viewer"]
    assert allowed_doc_roles("research") == ["viewer"]
    assert allowed_doc_roles("analyst") == ["viewer", "analyst"]
    assert allowed_doc_roles("admin") == ["viewer", "analyst", "admin"]

    assert normalize_tool_name("mcp_data-read_crm") == "read_crm"
    assert normalize_tool_name("mcp_actions-create_credit_request") == "create_credit_request"
    assert normalize_tool_name("read_erp") == "read_erp"

    id1 = derive_credit_request_id("hitl-same-key-123456")
    id2 = derive_credit_request_id("hitl-same-key-123456")
    id3 = derive_credit_request_id("hitl-other-key-999999")
    assert id1 == id2 and id1 != id3 and id1.startswith("R-")

    assert validate_credit_request_args("C-1001", 200_000_000, "Mở rộng chi nhánh", "key-12345678") == []
    assert len(validate_credit_request_args("BAD", 0, "", "short")) == 4
    assert len(validate_credit_request_args("C-1001", 6_000_000_000, "quá 5 tỷ", "valid-key-12345")) == 1

    with pytest.raises(ForbiddenError):
        require_tool_permission("read_erp", "viewer")

    assert extract_bearer_token("Bearer abc123") == "abc123"


def test_secret_redaction_and_traceparent():
    fake_api_key = "sk" + "-or" + "-v1-abcdefghijklmnop"
    raw = f"Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhIn0.sig1234567890 key={fake_api_key}"
    redacted = redact_secrets(raw)
    assert "eyJhbGciOiJIUzI1NiJ9" not in redacted
    assert fake_api_key not in redacted
    assert "[REDACTED]" in redacted

    tp, tid, sid = make_traceparent()
    assert tp == f"00-{tid}-{sid}-01"
    assert len(tid) == 32 and len(sid) == 16
