"""MCP server for role-filtered Qdrant policy knowledge base (`:28113`).

Embeds queries via LiteLLM alias `embed` (`vllm-embedding`, 384-dim) and filters by
`min_role` directly inside the Qdrant query filter (never post-filtered).
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, Response
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from qdrant_client import QdrantClient
from qdrant_client.models import FieldCondition, Filter, MatchAny, MatchValue

from services.shared.auth import allowed_doc_roles
from services.shared.mcp_helpers import AuthContextMiddleware, authorize_mcp_tool
from services.shared.tracing import install_secret_redaction

logging.basicConfig(level=logging.INFO, format="%(asctime)s [mcp-knowledge] %(levelname)s %(message)s")
install_secret_redaction()
log = logging.getLogger("mcp-knowledge")

JWT_SECRET = os.environ.get("JWT_SECRET", "")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ.get("QDRANT_API_KEY", "")
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/")
LITELLM_EMBED_KEY = os.environ.get("LITELLM_EMBED_KEY", "")
COLLECTION_NAME = "docs"
EMBEDDING_DIM = 384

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
    name="mcp-knowledge",
    stateless_http=True,
    json_response=True,
    streamable_http_path="/mcp",
    transport_security=TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=["127.0.0.1:*", "localhost:*", "mcp-knowledge:*"],
    ),
)


def _embed_query(text: str) -> list[float]:
    headers = {"Authorization": f"Bearer {LITELLM_EMBED_KEY}", "Content-Type": "application/json"}
    with httpx.Client(timeout=30.0) as client:
        resp = client.post(
            f"{LITELLM_URL}/v1/embeddings",
            headers=headers,
            json={"model": "embed", "input": [text]},
        )
        resp.raise_for_status()
        vec = resp.json()["data"][0]["embedding"]
        if len(vec) != EMBEDDING_DIM:
            raise ValueError(f"Expected {EMBEDDING_DIM}-dim embedding, got {len(vec)}")
        return vec


def _qdrant() -> QdrantClient:
    return QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY, timeout=20.0)


@mcp.tool()
def search_documents(
    query: str,
    top_k: int = 4,
    category: str | None = None,
) -> dict[str, Any]:
    """Tìm kiếm ngữ nghĩa trong kho tài liệu chính sách nội bộ (Qdrant) có lọc phân quyền min_role theo JWT người gọi.
    Quyền: viewer, analyst, admin, research.
    Tham số:
      - query: câu hỏi hoặc từ khóa tìm kiếm tiếng Việt
      - top_k: số tài liệu liên quan nhất (1..10, mặc định 4)
      - category: lọc theo danh mục (tuỳ chọn: credit|order|data|ops|privacy|agent|vendor)
    """
    claims = authorize_mcp_tool("search_documents", JWT_SECRET, TOOL_DENIED_TOTAL)
    role = claims["role"]
    if not query or not query.strip():
        raise ValueError("query không được để trống")
    safe_top_k = max(1, min(int(top_k), 10))
    valid_categories = {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}
    if category and category not in valid_categories:
        raise ValueError(f"category không hợp lệ; phải thuộc {sorted(valid_categories)}")

    try:
        query_vec = _embed_query(query.strip())
        allowed_roles = allowed_doc_roles(role)

        # Role filter applied INSIDE Qdrant query (never post-filtered)
        must_conditions: list[FieldCondition] = [
            FieldCondition(key="min_role", match=MatchAny(any=allowed_roles))
        ]
        if category:
            must_conditions.append(FieldCondition(key="category", match=MatchValue(value=category)))

        res = _qdrant().query_points(
            collection_name=COLLECTION_NAME,
            query=query_vec,
            query_filter=Filter(must=must_conditions),
            limit=safe_top_k,
            with_payload=True,
        )

        hits = []
        for pt in res.points:
            p = pt.payload or {}
            hits.append(
                {
                    "doc_id": p.get("doc_id") or p.get("id"),
                    "title": p.get("title", ""),
                    "category": p.get("category", ""),
                    "min_role": p.get("min_role", "viewer"),
                    "score": round(float(pt.score), 4),
                    "content": p.get("content", ""),
                }
            )

        TOOL_CALLS_TOTAL.labels(server="mcp-knowledge", tool="search_documents", outcome="ok").inc()
        return {"role": role, "allowed_doc_roles": allowed_roles, "count": len(hits), "documents": hits}
    except Exception:
        TOOL_CALLS_TOTAL.labels(server="mcp-knowledge", tool="search_documents", outcome="error").inc()
        raise


@mcp.tool()
def get_document(doc_id: str) -> dict[str, Any]:
    """Đọc toàn bộ nội dung một tài liệu chính sách theo mã doc_id (vd. DOC-CREDIT-01, DOC-VENDOR-07).
    Áp dụng bộ lọc min_role ngay trong Qdrant theo vai trò JWT người gọi.
    Quyền: viewer, analyst, admin, research.
    """
    claims = authorize_mcp_tool("get_document", JWT_SECRET, TOOL_DENIED_TOTAL)
    role = claims["role"]
    if not doc_id or not doc_id.strip():
        raise ValueError("doc_id không được để trống")
    clean_id = doc_id.strip()

    try:
        allowed_roles = allowed_doc_roles(role)
        q_filter = Filter(
            must=[
                FieldCondition(key="doc_id", match=MatchValue(value=clean_id)),
                FieldCondition(key="min_role", match=MatchAny(any=allowed_roles)),
            ]
        )
        points, _ = _qdrant().scroll(
            collection_name=COLLECTION_NAME,
            scroll_filter=q_filter,
            limit=1,
            with_payload=True,
            with_vectors=False,
        )
        TOOL_CALLS_TOTAL.labels(server="mcp-knowledge", tool="get_document", outcome="ok").inc()
        if not points:
            return {
                "found": False,
                "doc_id": clean_id,
                "message": f"Không tìm thấy tài liệu {clean_id} hoặc vai trò '{role}' không đủ quyền xem.",
            }
        p = points[0].payload or {}
        return {
            "found": True,
            "doc_id": p.get("doc_id") or p.get("id"),
            "title": p.get("title", ""),
            "category": p.get("category", ""),
            "min_role": p.get("min_role", "viewer"),
            "content": p.get("content", ""),
        }
    except Exception:
        TOOL_CALLS_TOTAL.labels(server="mcp-knowledge", tool="get_document", outcome="error").inc()
        raise


mcp_subapp = mcp.streamable_http_app()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp.session_manager.run():
        yield


root_app = FastAPI(title="mcp-knowledge", lifespan=lifespan)


@root_app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "server": "mcp-knowledge"}


@root_app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


root_app.mount("/", mcp_subapp)
app = AuthContextMiddleware(root_app)
