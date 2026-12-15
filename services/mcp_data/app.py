"""MCP server for read-only CRM, ERP, Gold Lakehouse, and OpenLineage tools (`:28112`)."""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Any

import httpx
import psycopg
from fastapi import FastAPI, Response
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from services.shared.auth import ACCOUNT_ID_RE
from services.shared.mcp_helpers import AuthContextMiddleware, authorize_mcp_tool
from services.shared.tracing import install_secret_redaction

logging.basicConfig(level=logging.INFO, format="%(asctime)s [mcp-data] %(levelname)s %(message)s")
install_secret_redaction()
log = logging.getLogger("mcp-data")

JWT_SECRET = os.environ.get("JWT_SECRET", "")
APP_DATABASE_URL = os.environ.get("APP_DATABASE_URL", "")
PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
PIPELINE_TOKEN = os.environ.get("PIPELINE_TOKEN", "")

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
    name="mcp-data",
    stateless_http=True,
    json_response=True,
    streamable_http_path="/mcp",
    transport_security=TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=["127.0.0.1:*", "localhost:*", "mcp-data:*"],
    ),
)


def _pipeline_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {PIPELINE_TOKEN}"}


@mcp.tool()
def describe_dataset(name: str | None = None) -> dict[str, Any]:
    """Mô tả cấu trúc bảng dữ liệu (CRM, ERP, Gold Lakehouse), định nghĩa chỉ số và phiên bản Gold hiện tại.
    Quyền: viewer, analyst, admin, research.
    Tham số:
      - name: tên tập dữ liệu cần xem chi tiết (tuỳ chọn: accounts, orders, credit_requests, account_facts, region_summary).
    """
    authorize_mcp_tool("describe_dataset", JWT_SECRET, TOOL_DENIED_TOTAL)
    try:
        with httpx.Client(timeout=15.0) as client:
            pub = client.get(f"{PIPELINE_URL}/publication", headers=_pipeline_headers()).json()
            tables = client.get(f"{PIPELINE_URL}/tables", headers=_pipeline_headers()).json()

        schemas = {
            "crm.accounts": {
                "columns": ["id (C-xxxx)", "display_name", "region", "segment (sme|mid|enterprise)", "status (active|paused|pending)", "credit_vnd", "updated_at"],
                "segment_caps_vnd": {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000},
            },
            "erp.orders": {
                "columns": ["id (O-xxxx)", "account_id", "amount_vnd", "status (draft|confirmed|paid)", "updated_at"],
                "access": "analyst/admin only via read_erp",
            },
            "erp.credit_requests": {
                "columns": ["id (R-xxxx)", "account_id", "requested_vnd", "reason", "status (submitted|approved|rejected)", "idempotency_key", "updated_at"],
                "access": "analyst/admin only",
            },
            "gold.account_facts": {
                "columns": ["account_id", "display_name", "region", "segment", "status", "credit_vnd", "confirmed_order_count", "confirmed_total_vnd", "open_credit_request_count"],
                "confirmed_total_vnd_definition": "Tổng amount_vnd của các đơn hàng có trạng thái confirmed và paid (nhất quán với serving.account_features).",
            },
            "gold.region_summary": {
                "columns": ["region", "account_count", "active_account_count", "total_credit_vnd", "confirmed_order_count", "confirmed_total_vnd", "open_credit_request_count"],
            },
        }
        if name:
            filtered = {k: v for k, v in schemas.items() if name.lower() in k.lower()}
            schemas = filtered or schemas

        TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="describe_dataset", outcome="ok").inc()
        return {
            "gold_version": pub.get("gold_version", 0),
            "published_at": pub.get("published_at"),
            "confirmed_statuses": pub.get("confirmed_statuses", ["confirmed", "paid"]),
            "delta_tables": tables,
            "schemas": schemas,
        }
    except Exception:
        TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="describe_dataset", outcome="error").inc()
        raise


@mcp.tool()
def read_crm(
    account_id: str | None = None,
    region: str | None = None,
    segment: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Tra cứu thông tin khách hàng trong bảng crm.accounts (tên, vùng, phân khúc, trạng thái, hạn mức tín dụng credit_vnd).
    Quyền: viewer, analyst, admin.
    Tham số:
      - account_id: mã khách hàng dạng C-xxxx (tuỳ chọn)
      - region: vùng kinh doanh (tuỳ chọn)
      - segment: phân khúc sme | mid | enterprise (tuỳ chọn)
      - limit: số bản ghi tối đa (1..100, mặc định 20)
    """
    authorize_mcp_tool("read_crm", JWT_SECRET, TOOL_DENIED_TOTAL)
    safe_limit = max(1, min(int(limit), 100))
    if account_id and not ACCOUNT_ID_RE.match(account_id.strip()):
        raise ValueError("account_id phải đúng dạng C-<số>")
    if segment and segment not in ("sme", "mid", "enterprise"):
        raise ValueError("segment phải thuộc sme, mid hoặc enterprise")

    try:
        clauses: list[str] = []
        params: list[Any] = []
        if account_id:
            clauses.append("id = %s")
            params.append(account_id.strip())
        if region:
            clauses.append("region ILIKE %s")
            params.append(f"%{region.strip()}%")
        if segment:
            clauses.append("segment = %s")
            params.append(segment)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT id, display_name, region, segment, status, credit_vnd, updated_at::text
            FROM crm.accounts
            {where_sql}
            ORDER BY id
            LIMIT %s
        """
        params.append(safe_limit)

        with psycopg.connect(APP_DATABASE_URL) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                cols = [d[0] for d in cur.description]
                rows = [dict(zip(cols, r)) for r in cur.fetchall()]

        TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="read_crm", outcome="ok").inc()
        return {"count": len(rows), "accounts": rows}
    except Exception:
        TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="read_crm", outcome="error").inc()
        raise


@mcp.tool()
def read_erp(
    account_id: str | None = None,
    kind: str = "orders",
    status: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Tra cứu dữ liệu giao dịch ERP: đơn hàng (kind='orders') hoặc yêu cầu nâng hạn mức (kind='credit_requests').
    Quyền: CHỈ analyst và admin (viewer bị từ chối 403).
    Tham số:
      - account_id: mã khách hàng dạng C-xxxx (tuỳ chọn)
      - kind: 'orders' hoặc 'credit_requests'
      - status: lọc trạng thái (orders: draft|confirmed|paid; credit_requests: submitted|approved|rejected)
      - limit: số bản ghi tối đa (1..100, mặc định 20)
    """
    authorize_mcp_tool("read_erp", JWT_SECRET, TOOL_DENIED_TOTAL)
    if kind not in ("orders", "credit_requests"):
        raise ValueError("kind phải là 'orders' hoặc 'credit_requests'")
    if account_id and not ACCOUNT_ID_RE.match(account_id.strip()):
        raise ValueError("account_id phải đúng dạng C-<số>")
    safe_limit = max(1, min(int(limit), 100))

    try:
        clauses: list[str] = []
        params: list[Any] = []
        if account_id:
            clauses.append("account_id = %s")
            params.append(account_id.strip())
        if status:
            clauses.append("status = %s")
            params.append(status.strip())
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

        if kind == "orders":
            sql = f"""
                SELECT id, account_id, amount_vnd, status, updated_at::text
                FROM erp.orders
                {where_sql}
                ORDER BY updated_at DESC, id DESC
                LIMIT %s
            """
        else:
            sql = f"""
                SELECT id, account_id, requested_vnd, reason, status, idempotency_key, updated_at::text
                FROM erp.credit_requests
                {where_sql}
                ORDER BY updated_at DESC, id DESC
                LIMIT %s
            """
        params.append(safe_limit)

        with psycopg.connect(APP_DATABASE_URL) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                cols = [d[0] for d in cur.description]
                rows = [dict(zip(cols, r)) for r in cur.fetchall()]

        TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="read_erp", outcome="ok").inc()
        return {"kind": kind, "count": len(rows), "records": rows}
    except Exception:
        TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="read_erp", outcome="error").inc()
        raise


@mcp.tool()
def query_gold(
    view: str = "account_facts",
    account_id: str | None = None,
) -> dict[str, Any]:
    """Truy vấn tầng Lakehouse Gold đã công bố (account_facts theo từng khách hàng hoặc region_summary theo vùng).
    Mọi kết quả đều kèm trường gold_version.
    Quyền: viewer, analyst, admin.
    Tham số:
      - view: 'account_facts' (cần account_id) hoặc 'region_summary'
      - account_id: mã khách hàng dạng C-xxxx khi view='account_facts'
    """
    authorize_mcp_tool("query_gold", JWT_SECRET, TOOL_DENIED_TOTAL)
    if view not in ("account_facts", "region_summary"):
        raise ValueError("view phải là 'account_facts' hoặc 'region_summary'")

    try:
        with httpx.Client(timeout=15.0) as client:
            if view == "account_facts":
                if not account_id or not ACCOUNT_ID_RE.match(account_id.strip()):
                    raise ValueError("Cần truyền account_id đúng dạng C-<số> cho view='account_facts'")
                resp = client.get(f"{PIPELINE_URL}/facts/{account_id.strip()}", headers=_pipeline_headers())
                if resp.status_code == 404:
                    pub = client.get(f"{PIPELINE_URL}/publication", headers=_pipeline_headers()).json()
                    TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="query_gold", outcome="ok").inc()
                    return {
                        "found": False,
                        "account_id": account_id.strip(),
                        "gold_version": pub.get("gold_version", 0),
                        "message": f"Không tìm thấy khách hàng {account_id.strip()} trong Gold",
                    }
                resp.raise_for_status()
                data = resp.json()
                TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="query_gold", outcome="ok").inc()
                return {"found": True, **data}
            else:
                resp = client.get(f"{PIPELINE_URL}/gold/region_summary", headers=_pipeline_headers())
                resp.raise_for_status()
                data = resp.json()
                TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="query_gold", outcome="ok").inc()
                return data
    except Exception:
        TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="query_gold", outcome="error").inc()
        raise


@mcp.tool()
def get_lineage(limit: int = 10) -> dict[str, Any]:
    """Lấy lịch sử nguồn gốc dữ liệu (OpenLineage RunEvents) và thông tin phiên bản Gold đang công bố.
    Quyền: viewer, analyst, admin.
    Tham số:
      - limit: số sự kiện OpenLineage gần nhất (1..50, mặc định 10)
    """
    authorize_mcp_tool("get_lineage", JWT_SECRET, TOOL_DENIED_TOTAL)
    safe_limit = max(1, min(int(limit), 50))
    try:
        with httpx.Client(timeout=15.0) as client:
            pub = client.get(f"{PIPELINE_URL}/publication", headers=_pipeline_headers()).json()
            lin = client.get(
                f"{PIPELINE_URL}/lineage/events",
                params={"limit": safe_limit},
                headers=_pipeline_headers(),
            ).json()
        TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="get_lineage", outcome="ok").inc()
        return {
            "gold_version": pub.get("gold_version", 0),
            "published_at": pub.get("published_at"),
            "cdc_delay_seconds": pub.get("cdc_delay_seconds"),
            "events": lin.get("events", []),
        }
    except Exception:
        TOOL_CALLS_TOTAL.labels(server="mcp-data", tool="get_lineage", outcome="error").inc()
        raise


mcp_subapp = mcp.streamable_http_app()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp.session_manager.run():
        yield


root_app = FastAPI(title="mcp-data", lifespan=lifespan)


@root_app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "server": "mcp-data"}


@root_app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


root_app.mount("/", mcp_subapp)
app = AuthContextMiddleware(root_app)
