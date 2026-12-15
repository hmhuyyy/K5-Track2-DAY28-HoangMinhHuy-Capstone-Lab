"""MCP server for idempotent ERP write actions (`:28114`).

Only `analyst` and `admin` roles may invoke `create_credit_request`.
Uses PostgreSQL role `agent_app` (which has ONLY INSERT + SELECT on `erp.credit_requests`).
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from fastapi import FastAPI, Response
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from services.shared.auth import derive_credit_request_id, validate_credit_request_args
from services.shared.mcp_helpers import AuthContextMiddleware, authorize_mcp_tool
from services.shared.tracing import install_secret_redaction

logging.basicConfig(level=logging.INFO, format="%(asctime)s [mcp-actions] %(levelname)s %(message)s")
install_secret_redaction()
log = logging.getLogger("mcp-actions")

JWT_SECRET = os.environ.get("JWT_SECRET", "")
APP_DATABASE_URL = os.environ.get("APP_DATABASE_URL", "")

TOOL_CALLS_TOTAL = Counter(
    "day28_mcp_tool_calls_total",
    "Total MCP tool invocations",
    ["server", "tool", "outcome"],
)
TOOL_DENIED_TOTAL = Counter(
    "day28_agent_tool_denied_total",
    "Total denied tool invocations by tool and role",
    ["tool", "role"],
)

mcp = FastMCP(
    name="mcp-actions",
    stateless_http=True,
    json_response=True,
    streamable_http_path="/mcp",
    transport_security=TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=["127.0.0.1:*", "localhost:*", "mcp-actions:*"],
    ),
)


def execute_create_credit_request(
    dsn: str,
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
) -> dict[str, Any]:
    """Core idempotent write logic separated for direct unit testing."""
    clean_account = account_id.strip() if isinstance(account_id, str) else account_id
    clean_reason = reason.strip() if isinstance(reason, str) else reason
    clean_key = idempotency_key.strip() if isinstance(idempotency_key, str) else idempotency_key

    errors = validate_credit_request_args(clean_account, requested_vnd, clean_reason, clean_key)
    if errors:
        raise ValueError("; ".join(errors))

    request_id = derive_credit_request_id(clean_key)

    with psycopg.connect(dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            # Verify account exists in CRM
            cur.execute("SELECT id FROM crm.accounts WHERE id = %s", (clean_account,))
            if cur.fetchone() is None:
                raise ValueError(f"Khách hàng {clean_account} không tồn tại trong hệ thống CRM")

            # Idempotent insert using UNIQUE(idempotency_key)
            cur.execute(
                """
                INSERT INTO erp.credit_requests (
                    id, account_id, requested_vnd, reason, status, idempotency_key, updated_at
                ) VALUES (%s, %s, %s, %s, 'submitted', %s, NOW())
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, status
                """,
                (request_id, clean_account, int(requested_vnd), clean_reason, clean_key),
            )
            inserted = cur.fetchone()
            if inserted is not None:
                conn.commit()
                return {
                    "request_id": inserted[0],
                    "status": inserted[1],
                    "created": True,
                    "idempotent_replay": False,
                    "account_id": clean_account,
                    "requested_vnd": int(requested_vnd),
                }

            # Replay: fetch existing row by idempotency_key
            cur.execute(
                "SELECT id, status, account_id, requested_vnd FROM erp.credit_requests WHERE idempotency_key = %s",
                (clean_key,),
            )
            existing = cur.fetchone()
            conn.commit()
            if existing is None:
                raise RuntimeError("Concurrent conflict without existing row")
            return {
                "request_id": existing[0],
                "status": existing[1],
                "created": False,
                "idempotent_replay": True,
                "account_id": existing[2],
                "requested_vnd": int(existing[3]),
            }


@mcp.tool()
def create_credit_request(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
) -> dict[str, Any]:
    """Tạo yêu cầu nâng hạn mức tín dụng mới trong bảng erp.credit_requests (trạng thái submitted, idempotent).
    Quyền: CHỈ analyst và admin (viewer bị từ chối 403).
    Ràng buộc:
      - account_id: mã khách hàng tồn tại dạng C-<số>
      - requested_vnd: số tiền đề nghị > 0 và <= 5.000.000.000 VND
      - reason: lý do nghiệp vụ không rỗng
      - idempotency_key: khóa chống trùng dài 8..80 ký tự (mã R-<số> suy ra xác định từ khóa này)
    """
    authorize_mcp_tool("create_credit_request", JWT_SECRET, TOOL_DENIED_TOTAL)
    try:
        res = execute_create_credit_request(
            dsn=APP_DATABASE_URL,
            account_id=account_id,
            requested_vnd=int(requested_vnd),
            reason=reason,
            idempotency_key=idempotency_key,
        )
        TOOL_CALLS_TOTAL.labels(server="mcp-actions", tool="create_credit_request", outcome="ok").inc()
        return res
    except Exception:
        TOOL_CALLS_TOTAL.labels(server="mcp-actions", tool="create_credit_request", outcome="error").inc()
        raise


mcp_subapp = mcp.streamable_http_app()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp.session_manager.run():
        yield


root_app = FastAPI(title="mcp-actions", lifespan=lifespan)


@root_app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "server": "mcp-actions"}


@root_app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


root_app.mount("/", mcp_subapp)
app = AuthContextMiddleware(root_app)
