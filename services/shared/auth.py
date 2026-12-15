"""Shared JWT HS256 authentication and RBAC matrix for Capstone Day 28.

Enforced independently at BOTH Layer 1 (agent-api) and Layer 2 (each MCP server).
"""

from __future__ import annotations

import hashlib
import re
import time
from typing import Any

import jwt

JWT_ISSUER = "vin-day28"
JWT_ALGORITHM = "HS256"

VALID_ROLES = frozenset({"viewer", "analyst", "admin", "research"})

# Document min_role hierarchy enforced in Qdrant queries (never post-filtered)
ALLOWED_DOC_ROLES: dict[str, list[str]] = {
    "viewer": ["viewer"],
    "research": ["viewer"],
    "analyst": ["viewer", "analyst"],
    "admin": ["viewer", "analyst", "admin"],
}

# Exact tool authorization matrix from docs/API-SPEC.md
TOOL_ROLES: dict[str, frozenset[str]] = {
    "describe_dataset": frozenset({"viewer", "analyst", "admin", "research"}),
    "read_crm": frozenset({"viewer", "analyst", "admin"}),
    "read_erp": frozenset({"analyst", "admin"}),
    "query_gold": frozenset({"viewer", "analyst", "admin"}),
    "get_lineage": frozenset({"viewer", "analyst", "admin"}),
    "search_documents": frozenset({"viewer", "analyst", "admin", "research"}),
    "get_document": frozenset({"viewer", "analyst", "admin", "research"}),
    "create_credit_request": frozenset({"analyst", "admin"}),
    "run_python": frozenset({"viewer", "analyst", "admin"}),
    "ask_research_agent": frozenset({"analyst", "admin"}),
}

ACCOUNT_ID_RE = re.compile(r"^C-[0-9]+$")
MAX_CREDIT_REQUEST_VND = 5_000_000_000


class AuthError(Exception):
    def __init__(self, message: str, status_code: int = 401) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code


class ForbiddenError(AuthError):
    def __init__(self, message: str) -> None:
        super().__init__(message, status_code=403)


def issue_token(sub: str, role: str, secret: str, ttl_seconds: int = 3600) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Invalid role: {role}")
    if not secret:
        raise ValueError("JWT secret must not be empty")
    now = int(time.time())
    payload = {
        "iss": JWT_ISSUER,
        "sub": sub,
        "role": role,
        "iat": now,
        "exp": now + int(ttl_seconds),
    }
    return jwt.encode(payload, secret, algorithm=JWT_ALGORITHM)


def verify_token(token: str, secret: str) -> dict[str, Any]:
    """Strictly verify HS256 JWT (rejects 'none', requires iss='vin-day28', exp, sub, role)."""
    if not token or not secret:
        raise AuthError("Missing token or secret", status_code=401)
    try:
        header = jwt.get_unverified_header(token)
    except jwt.InvalidTokenError as exc:
        raise AuthError(f"Malformed JWT header: {exc}", status_code=401) from exc

    if header.get("alg") != JWT_ALGORITHM:
        raise AuthError(f"Unsupported JWT algorithm: {header.get('alg')}", status_code=401)

    try:
        claims = jwt.decode(
            token,
            secret,
            algorithms=[JWT_ALGORITHM],
            issuer=JWT_ISSUER,
            options={"require": ["exp", "sub", "role", "iss"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise AuthError("Token expired", status_code=401) from exc
    except jwt.InvalidTokenError as exc:
        raise AuthError(f"Invalid token: {exc}", status_code=401) from exc

    role = claims.get("role")
    sub = claims.get("sub")
    if not isinstance(sub, str) or not sub.strip():
        raise AuthError("Invalid sub claim", status_code=401)
    if role not in VALID_ROLES:
        raise ForbiddenError(f"Unknown role: {role}")

    return claims


def extract_bearer_token(auth_header: str | None) -> str:
    if not auth_header:
        raise AuthError("Missing Authorization header", status_code=401)
    parts = auth_header.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise AuthError("Expected 'Authorization: Bearer <token>'", status_code=401)
    return parts[1].strip()


def is_tool_allowed(tool_name: str, role: str) -> bool:
    short = normalize_tool_name(tool_name)
    allowed = TOOL_ROLES.get(short)
    if allowed is None:
        return False
    return role in allowed


def require_tool_permission(tool_name: str, role: str) -> None:
    short = normalize_tool_name(tool_name)
    if short not in TOOL_ROLES:
        raise ForbiddenError(f"Unknown tool: {short}")
    if role not in TOOL_ROLES[short]:
        raise ForbiddenError(f"Role '{role}' is not permitted to invoke tool '{short}'")


def allowed_doc_roles(role: str) -> list[str]:
    if role not in ALLOWED_DOC_ROLES:
        raise ForbiddenError(f"Unknown role for document filtering: {role}")
    return list(ALLOWED_DOC_ROLES[role])


def normalize_tool_name(name: str) -> str:
    """Convert prefixed gateway tool names like 'mcp_data-read_crm' -> 'read_crm'."""
    for prefix in ("mcp_data-", "mcp_knowledge-", "mcp_actions-", "mcp-data-", "mcp-knowledge-", "mcp-actions-"):
        if name.startswith(prefix):
            return name[len(prefix) :]
    if "__" in name:
        tail = name.split("__")[-1]
        if tail in TOOL_ROLES:
            return tail
    return name


def derive_credit_request_id(idempotency_key: str) -> str:
    """Deterministically derive `R-<digits>` ID from idempotency_key (outside seed range 10001..10300)."""
    digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
    num = 10_000_000 + (int(digest[:10], 16) % 89_999_999)
    return f"R-{num}"


def validate_credit_request_args(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str | None = None,
) -> list[str]:
    """Return list of validation errors (empty list = valid)."""
    errors: list[str] = []
    if not isinstance(account_id, str) or not ACCOUNT_ID_RE.match(account_id.strip()):
        errors.append("account_id phải đúng dạng C-<số> (ví dụ C-1001)")
    if not isinstance(requested_vnd, int) or isinstance(requested_vnd, bool):
        errors.append("requested_vnd phải là số nguyên (VND)")
    elif requested_vnd <= 0 or requested_vnd > MAX_CREDIT_REQUEST_VND:
        errors.append(f"requested_vnd phải nằm trong khoảng 1 .. {MAX_CREDIT_REQUEST_VND:,} VND")
    if not isinstance(reason, str) or not reason.strip():
        errors.append("reason không được để trống")
    if idempotency_key is not None:
        if not isinstance(idempotency_key, str) or not (8 <= len(idempotency_key.strip()) <= 80):
            errors.append("idempotency_key phải có độ dài từ 8 đến 80 ký tự")
    return errors
