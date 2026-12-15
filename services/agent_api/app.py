"""Agent API (`:28101`): FastAPI + LangChain `create_agent` + LangGraph Postgres checkpointer.

Features:
- HS256 JWT auth (`/auth/login`, two-layer RBAC with MCP servers)
- Thread isolation via `<sub>:<thread_id>` in Postgres (`AsyncPostgresSaver`)
- Human-in-the-Loop (`interrupt` + `/chat/resume` restricted to `analyst`/`admin`)
- Deterministic intent-based `idempotency_key` for `create_credit_request`
- MCP tool routing via LiteLLM `/mcp` (with per-role catalog caching + JWT forwarding + traceparent)
- Hardened Python sandbox (`run_python`) and A2A Research Agent (`ask_research_agent`)
- Langfuse v3 OpenTelemetry trace (`agent-chat`, `session.id=<sub>:<thread_id>`) + W3C `traceparent`
  propagation to LiteLLM for end-to-end trace correlation
- Strict secret redaction in logs and traces
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import StructuredTool
from langchain_openai import ChatOpenAI
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.types import Command, interrupt
from opentelemetry import propagate, trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

try:
    from langchain.agents import create_agent as _create_agent_fn

    _USE_CREATE_AGENT_V1 = True
except ImportError:  # pragma: no cover
    from langgraph.prebuilt import create_react_agent as _create_agent_fn

    _USE_CREATE_AGENT_V1 = False

from services.agent_api.prompts import SYSTEM_PROMPT
from services.shared.auth import (
    TOOL_ROLES,
    AuthError,
    extract_bearer_token,
    is_tool_allowed,
    issue_token,
    normalize_tool_name,
    validate_credit_request_args,
    verify_token,
)
from services.shared.mcp_helpers import call_mcp_tool, list_mcp_tools
from services.shared.tracing import install_secret_redaction, make_traceparent, redact_secrets

logging.basicConfig(level=logging.INFO, format="%(asctime)s [agent-api] %(levelname)s %(message)s")
install_secret_redaction()
log = logging.getLogger("agent-api")

# Configuration
JWT_SECRET = os.environ.get("JWT_SECRET", "")
ANALYST_PASSWORD = os.environ.get("ANALYST_PASSWORD", "")
VIEWER_PASSWORD = os.environ.get("VIEWER_PASSWORD", "")
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "")
AGENT_DATABASE_URL = os.environ.get("AGENT_DATABASE_URL", "")
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/")
LITELLM_API_KEY = os.environ.get("LITELLM_API_KEY", "")
MCP_DATA_URL = os.environ.get("MCP_DATA_URL", "http://mcp-data:8000/mcp")
MCP_KNOWLEDGE_URL = os.environ.get("MCP_KNOWLEDGE_URL", "http://mcp-knowledge:8000/mcp")
MCP_ACTIONS_URL = os.environ.get("MCP_ACTIONS_URL", "http://mcp-actions:8000/mcp")
SANDBOX_URL = os.environ.get("SANDBOX_URL", "http://sandbox-runner:8000").rstrip("/")
SANDBOX_TOKEN = os.environ.get("SANDBOX_TOKEN", "")
RESEARCH_AGENT_URL = os.environ.get("RESEARCH_AGENT_URL", "http://research-agent:8000").rstrip("/")
A2A_TOKEN = os.environ.get("A2A_TOKEN", "")
LANGFUSE_HOST = os.environ.get("LANGFUSE_HOST", "http://langfuse-web:3000").rstrip("/")
LANGFUSE_PUBLIC_KEY = os.environ.get("LANGFUSE_PUBLIC_KEY", "")
LANGFUSE_SECRET_KEY = os.environ.get("LANGFUSE_SECRET_KEY", "")
LLM_MAX_TOKENS = int(os.environ.get("LLM_MAX_TOKENS", "4096"))
LLM_REASONING_EFFORT = os.environ.get("LLM_REASONING_EFFORT", "").strip()

# Cache tool_call_id -> provider_specific_fields (e.g. Gemini thought_signature)
# so OpenAI-format ChatOpenAI preserves signatures across multi-turn tool loops
# without altering requests for OpenAI/Anthropic/OpenRouter models.
_THOUGHT_SIG_CACHE: dict[str, dict[str, Any]] = {}
_PROVIDER_NEEDS_THOUGHT_SIG: bool = False


class ThoughtSignatureTransport(httpx.AsyncBaseTransport):
    """Transparently preserves provider_specific_fields (thought_signature) on ChatOpenAI -> LiteLLM calls."""

    def __init__(self) -> None:
        self._inner = httpx.AsyncHTTPTransport()

    def _inject_signatures(self, body_dict: dict[str, Any], force_skip_sentinel: bool = False) -> bool:
        modified = False
        for msg in body_dict.get("messages") or []:
            if not isinstance(msg, dict) or msg.get("role") != "assistant":
                continue
            for tc in msg.get("tool_calls") or []:
                if not isinstance(tc, dict) or tc.get("provider_specific_fields"):
                    continue
                tc_id = str(tc.get("id", ""))
                if tc_id in _THOUGHT_SIG_CACHE:
                    tc["provider_specific_fields"] = _THOUGHT_SIG_CACHE[tc_id]
                    modified = True
                elif force_skip_sentinel or _PROVIDER_NEEDS_THOUGHT_SIG:
                    tc["provider_specific_fields"] = {
                        "thought_signature": "skip_thought_signature_validator"
                    }
                    modified = True
        return modified

    def _rebuild_request(self, request: httpx.Request, body_dict: dict[str, Any]) -> httpx.Request:
        new_bytes = json.dumps(body_dict, ensure_ascii=False).encode("utf-8")
        headers = dict(request.headers)
        headers["content-length"] = str(len(new_bytes))
        return httpx.Request(
            method=request.method,
            url=request.url,
            headers=headers,
            content=new_bytes,
            extensions=request.extensions,
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        global _PROVIDER_NEEDS_THOUGHT_SIG
        is_chat = request.method.upper() == "POST" and request.url.path.endswith("/chat/completions")
        orig_body: dict[str, Any] | None = None

        if is_chat and request.content:
            try:
                orig_body = json.loads(request.content.decode("utf-8"))
                if self._inject_signatures(orig_body, force_skip_sentinel=False):
                    request = self._rebuild_request(request, orig_body)
            except Exception:
                orig_body = None

        resp = await self._inner.handle_async_request(request)
        if not is_chat:
            return resp

        raw = await resp.aread()
        # Handle post-restart checkpoint replay where in-memory cache was cleared
        if resp.status_code == 400 and orig_body is not None and b"thought_signature" in raw:
            _PROVIDER_NEEDS_THOUGHT_SIG = True
            if self._inject_signatures(orig_body, force_skip_sentinel=True):
                retry_req = self._rebuild_request(request, orig_body)
                resp = await self._inner.handle_async_request(retry_req)
                raw = await resp.aread()

        if resp.status_code == 200 and raw:
            try:
                data = json.loads(raw.decode("utf-8"))
                for choice in data.get("choices") or []:
                    msg = (choice or {}).get("message") or {}
                    for tc in msg.get("tool_calls") or []:
                        psf = tc.get("provider_specific_fields") if isinstance(tc, dict) else None
                        tc_id = str(tc.get("id", "")) if isinstance(tc, dict) else ""
                        if psf and tc_id:
                            _THOUGHT_SIG_CACHE[tc_id] = psf
                            _PROVIDER_NEEDS_THOUGHT_SIG = True
                            if len(_THOUGHT_SIG_CACHE) > 2000:
                                _THOUGHT_SIG_CACHE.clear()
            except Exception:
                pass

        return httpx.Response(
            status_code=resp.status_code,
            headers=resp.headers,
            content=raw,
            request=request,
        )

    async def aclose(self) -> None:
        await self._inner.aclose()

TOOL_SERVER_MAP = {
    "describe_dataset": ("mcp_data", MCP_DATA_URL),
    "read_crm": ("mcp_data", MCP_DATA_URL),
    "read_erp": ("mcp_data", MCP_DATA_URL),
    "query_gold": ("mcp_data", MCP_DATA_URL),
    "get_lineage": ("mcp_data", MCP_DATA_URL),
    "search_documents": ("mcp_knowledge", MCP_KNOWLEDGE_URL),
    "get_document": ("mcp_knowledge", MCP_KNOWLEDGE_URL),
    "create_credit_request": ("mcp_actions", MCP_ACTIONS_URL),
}

# Prometheus metrics (exact required names from docs/API-SPEC.md)
CHATS_TOTAL = Counter(
    "day28_agent_chats_total",
    "Total agent chat turns by outcome",
    ["outcome"],
)
CHAT_SECONDS = Histogram(
    "day28_agent_chat_seconds",
    "End-to-end latency of agent chat turns in seconds",
    buckets=(0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 15.0, 20.0, 30.0, 60.0),
)
TOOL_DENIED_TOTAL = Counter(
    "day28_agent_tool_denied_total",
    "Total denied tool calls by tool and role",
    ["tool", "role"],
)
TOOL_CALLS_TOTAL = Counter(
    "day28_agent_tool_calls_total",
    "Total executed tool calls by short tool name",
    ["tool"],
)


def _setup_otel_tracer() -> trace.Tracer:
    resource = Resource.create({"service.name": "agent-api", "deployment.environment": "vin-day28"})
    provider = TracerProvider(resource=resource)
    if LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY and LANGFUSE_HOST:
        basic = base64.b64encode(f"{LANGFUSE_PUBLIC_KEY}:{LANGFUSE_SECRET_KEY}".encode("utf-8")).decode("ascii")
        exporter = OTLPSpanExporter(
            endpoint=f"{LANGFUSE_HOST}/api/public/otel/v1/traces",
            headers={"Authorization": f"Basic {basic}"},
            timeout=10,
        )
        provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    return trace.get_tracer("agent-api")


TRACER = _setup_otel_tracer()

# Role-scoped MCP catalog cache (TTL = 5 minutes per pseudocode/03-auth-mcp.md)
_MCP_CATALOG_CACHE: dict[str, tuple[float, dict[str, str]]] = {}
_MCP_CATALOG_TTL = 300.0


def _current_traceparent() -> str:
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    if "traceparent" in carrier:
        return carrier["traceparent"]
    tp, _, _ = make_traceparent()
    return tp


async def _get_litellm_mcp_map(role: str, user_jwt: str, traceparent: str) -> dict[str, str]:
    """Fetch & cache tool short_name -> gateway_tool_name from LiteLLM /mcp (TTL 5 min)."""
    now = time.time()
    cached = _MCP_CATALOG_CACHE.get(role)
    if cached and (now - cached[0]) < _MCP_CATALOG_TTL:
        return cached[1]

    headers = _litellm_mcp_headers(user_jwt, traceparent)
    mapping: dict[str, str] = {}
    try:
        tools = await list_mcp_tools(f"{LITELLM_URL}/mcp", headers=headers, timeout=15.0)
        for item in tools:
            gw_name = item.get("name", "")
            short = normalize_tool_name(gw_name)
            if short in TOOL_SERVER_MAP:
                mapping[short] = gw_name
    except Exception as exc:
        log.warning("LiteLLM /mcp tools/list unavailable (%s); will use direct MCP fallback", exc)

    _MCP_CATALOG_CACHE[role] = (now, mapping)
    return mapping


def _litellm_mcp_headers(user_jwt: str, traceparent: str) -> dict[str, str]:
    bearer_user = f"Bearer {user_jwt}"
    return {
        "Authorization": f"Bearer {LITELLM_API_KEY}",
        "x-mcp-mcp_data-authorization": bearer_user,
        "x-mcp-mcp_knowledge-authorization": bearer_user,
        "x-mcp-mcp_actions-authorization": bearer_user,
        "traceparent": traceparent,
    }


async def _invoke_mcp_backend(
    short_tool: str,
    arguments: dict[str, Any],
    role: str,
    user_jwt: str,
    traceparent: str,
) -> Any:
    """Call MCP tool via LiteLLM /mcp (forwarding user JWT + traceparent), with safe direct fallback."""
    gw_map = await _get_litellm_mcp_map(role, user_jwt, traceparent)
    gw_name = gw_map.get(short_tool)
    if gw_name:
        try:
            return await call_mcp_tool(
                url=f"{LITELLM_URL}/mcp",
                tool_name=gw_name,
                arguments=arguments,
                headers=_litellm_mcp_headers(user_jwt, traceparent),
                timeout=35.0,
            )
        except PermissionError:
            raise
        except Exception as exc:
            log.warning("LiteLLM /mcp call for %s failed (%s); falling back to direct MCP server", short_tool, exc)

    _, direct_url = TOOL_SERVER_MAP[short_tool]
    return await call_mcp_tool(
        url=direct_url,
        tool_name=short_tool,
        arguments=arguments,
        headers={"Authorization": f"Bearer {user_jwt}", "traceparent": traceparent},
        timeout=35.0,
    )


async def _invoke_sandbox(code: str) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.post(
            f"{SANDBOX_URL}/run",
            headers={"Authorization": f"Bearer {SANDBOX_TOKEN}", "Content-Type": "application/json"},
            json={"code": code},
        )
        resp.raise_for_status()
        return resp.json()


async def _invoke_research_agent(question: str) -> dict[str, Any]:
    payload = {
        "jsonrpc": "2.0",
        "id": uuid.uuid4().hex[:12],
        "method": "message/send",
        "params": {
            "message": {
                "messageId": uuid.uuid4().hex,
                "role": "user",
                "parts": [{"kind": "text", "text": question}],
            }
        },
    }
    async with httpx.AsyncClient(timeout=60.0) as client:
        resp = await client.post(
            f"{RESEARCH_AGENT_URL}/",
            headers={
                "Authorization": f"Bearer {A2A_TOKEN}",
                "Content-Type": "application/json",
                "traceparent": _current_traceparent(),
            },
            json=payload,
        )
        resp.raise_for_status()
        rpc = resp.json()

    if "error" in rpc and rpc["error"]:
        raise RuntimeError(f"A2A error: {rpc['error']}")

    result = rpc.get("result") or {}
    answer_text = ""
    sources: list[str] = []

    for artifact in result.get("artifacts", []) or []:
        aname = artifact.get("name", "")
        parts = artifact.get("parts", []) or []
        joined = "\n".join(p.get("text", "") for p in parts if isinstance(p, dict) and p.get("text"))
        if aname == "answer":
            answer_text = joined
        elif aname == "sources":
            try:
                sources = json.loads(joined)
            except Exception:
                sources = [joined] if joined else []

    if not answer_text:
        status_msg = (result.get("status") or {}).get("message") or {}
        parts = status_msg.get("parts", []) or []
        answer_text = "\n".join(p.get("text", "") for p in parts if isinstance(p, dict) and p.get("text"))

    state = (result.get("status") or {}).get("state", "completed")
    return {"state": state, "answer": answer_text, "sources": sources}


def compute_hitl_idempotency_key(thread_key: str, account_id: str, requested_vnd: int, reason: str) -> str:
    """Deterministic idempotency key from intent (thread_key, account_id, requested_vnd, normalized reason)."""
    norm_reason = " ".join(reason.strip().rstrip(".!?;:").lower().split())
    raw = f"{thread_key}|{account_id.strip()}|{int(requested_vnd)}|{norm_reason}"
    return f"hitl-{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:32]}"


# ---------------- Tool Pydantic Input Schemas ----------------

class DescribeDatasetInput(BaseModel):
    name: str | None = Field(default=None, description="Tên tập dữ liệu cần mô tả (tuỳ chọn)")


class ReadCrmInput(BaseModel):
    account_id: str | None = Field(default=None, description="Mã khách hàng C-<số>")
    region: str | None = Field(default=None, description="Vùng kinh doanh")
    segment: str | None = Field(default=None, description="Phân khúc: sme, mid, enterprise")
    limit: int = Field(default=20, description="Số bản ghi tối đa (1..100)")


class ReadErpInput(BaseModel):
    account_id: str | None = Field(default=None, description="Mã khách hàng C-<số>")
    kind: str = Field(default="orders", description="'orders' hoặc 'credit_requests'")
    status: str | None = Field(default=None, description="Lọc theo trạng thái")
    limit: int = Field(default=20, description="Số bản ghi tối đa (1..100)")


class QueryGoldInput(BaseModel):
    view: str = Field(default="account_facts", description="'account_facts' hoặc 'region_summary'")
    account_id: str | None = Field(default=None, description="Mã khách hàng C-<số> (bắt buộc khi view='account_facts')")


class GetLineageInput(BaseModel):
    limit: int = Field(default=10, description="Số sự kiện OpenLineage gần nhất")


class SearchDocumentsInput(BaseModel):
    query: str = Field(..., description="Câu hỏi hoặc từ khóa tiếng Việt cần tra cứu tài liệu chính sách")
    top_k: int = Field(default=4, description="Số tài liệu liên quan nhất (1..10)")
    category: str | None = Field(default=None, description="Danh mục: credit|order|data|ops|privacy|agent|vendor")


class GetDocumentInput(BaseModel):
    doc_id: str = Field(..., description="Mã tài liệu dạng DOC-<NHÓM>-<NN>")


class CreateCreditRequestInput(BaseModel):
    account_id: str = Field(..., description="Mã khách hàng dạng C-<số>")
    requested_vnd: int = Field(..., description="Số tiền nâng hạn mức đề nghị (> 0 và <= 5.000.000.000 VND)")
    reason: str = Field(..., description="Lý do nghiệp vụ rõ ràng")


class RunPythonInput(BaseModel):
    code: str = Field(..., description="Đoạn mã Python thuần để chạy trong sandbox không mạng")


class AskResearchAgentInput(BaseModel):
    question: str = Field(..., description="Câu hỏi nghiên cứu chính sách nội bộ gửi tới research-agent qua A2A")


# ---------------- Agent Builder ----------------

class TurnTracker:
    def __init__(self, session_id: str) -> None:
        self.session_id = session_id
        self.tool_calls: list[str] = []
        self.denied_tools: list[str] = []

    def record_call(self, name: str) -> None:
        short = normalize_tool_name(name)
        if short not in self.tool_calls:
            self.tool_calls.append(short)

    def record_denied(self, name: str) -> None:
        short = normalize_tool_name(name)
        if short not in self.denied_tools:
            self.denied_tools.append(short)


def _build_tools(
    user_claims: dict[str, Any],
    user_jwt: str,
    thread_key: str,
    tracker: TurnTracker,
) -> list[StructuredTool]:
    role = user_claims["role"]
    sub = user_claims["sub"]

    def make_denied_tool(tool_name: str, description: str, schema: type[BaseModel]) -> StructuredTool:
        async def _denied(**kwargs: Any) -> str:
            tracker.record_denied(tool_name)
            TOOL_DENIED_TOTAL.labels(tool=tool_name, role=role).inc()
            with TRACER.start_as_current_span(f"TOOL:{tool_name}") as span:
                span.set_attribute("langfuse.session.id", thread_key)
                span.set_attribute("tool.name", tool_name)
                span.set_attribute("tool.denied", True)
                span.set_attribute("user.role", role)
            return f"TỪ CHỐI (403): Vai trò '{role}' không có quyền sử dụng công cụ '{tool_name}'."

        return StructuredTool.from_function(
            coroutine=_denied,
            name=tool_name,
            description=description,
            args_schema=schema,
        )

    def make_mcp_tool(tool_name: str, description: str, schema: type[BaseModel]) -> StructuredTool:
        if not is_tool_allowed(tool_name, role):
            return make_denied_tool(tool_name, description, schema)

        async def _exec(**kwargs: Any) -> str:
            clean_args = {k: v for k, v in kwargs.items() if v is not None}
            tp = _current_traceparent()
            with TRACER.start_as_current_span(f"TOOL:{tool_name}") as span:
                span.set_attribute("langfuse.session.id", thread_key)
                span.set_attribute("tool.name", tool_name)
                span.set_attribute("langfuse.observation.input", redact_secrets(json.dumps(clean_args, ensure_ascii=False)))
                try:
                    res = await _invoke_mcp_backend(tool_name, clean_args, role, user_jwt, tp)
                    tracker.record_call(tool_name)
                    TOOL_CALLS_TOTAL.labels(tool=tool_name).inc()
                    out_str = json.dumps(res, ensure_ascii=False)
                    span.set_attribute("langfuse.observation.output", redact_secrets(out_str[:2000]))
                    return out_str
                except PermissionError as exc:
                    tracker.record_denied(tool_name)
                    TOOL_DENIED_TOTAL.labels(tool=tool_name, role=role).inc()
                    span.set_attribute("tool.denied", True)
                    return f"TỪ CHỐI (403): {exc}"
                except Exception as exc:
                    span.set_attribute("error", True)
                    return f"LỖI CÔNG CỤ ({tool_name}): {exc}"

        return StructuredTool.from_function(
            coroutine=_exec,
            name=tool_name,
            description=description,
            args_schema=schema,
        )

    # HITL-wrapped create_credit_request
    if not is_tool_allowed("create_credit_request", role):
        credit_tool = make_denied_tool(
            "create_credit_request",
            "Tạo yêu cầu nâng hạn mức tín dụng trong ERP (chỉ analyst/admin, yêu cầu duyệt người).",
            CreateCreditRequestInput,
        )
    else:
        async def _hitl_create_credit_request(account_id: str, requested_vnd: int, reason: str) -> str:
            # Validate BEFORE interrupting (prevents spurious interrupt on bad model args)
            errors = validate_credit_request_args(account_id, int(requested_vnd), reason)
            if errors:
                return f"THAM SỐ KHÔNG HỢP LỆ: {'; '.join(errors)}"

            clean_account = account_id.strip()
            clean_reason = reason.strip()
            amount = int(requested_vnd)

            # Pause graph and checkpoint to Postgres waiting for human decision
            decision = interrupt(
                {
                    "action": "create_credit_request",
                    "account_id": clean_account,
                    "requested_vnd": amount,
                    "reason": clean_reason,
                    "requested_by": sub,
                    "message": (
                        f"Yêu cầu phê duyệt nâng hạn mức {amount:,} VND cho khách hàng "
                        f"{clean_account}. Lý do: {clean_reason}"
                    ),
                }
            )

            approved = bool(decision.get("approved")) if isinstance(decision, dict) else bool(decision)
            if not approved:
                return "Người duyệt đã từ chối yêu cầu nâng hạn mức. Không có bản ghi nào được ghi vào ERP."

            approver_jwt = (decision.get("approver_jwt") if isinstance(decision, dict) else None) or user_jwt
            approver_role = (decision.get("role") if isinstance(decision, dict) else None) or role
            idem_key = compute_hitl_idempotency_key(thread_key, clean_account, amount, clean_reason)

            tp = _current_traceparent()
            with TRACER.start_as_current_span("TOOL:create_credit_request") as span:
                span.set_attribute("langfuse.session.id", thread_key)
                span.set_attribute("tool.name", "create_credit_request")
                span.set_attribute(
                    "langfuse.observation.input",
                    json.dumps({"account_id": clean_account, "requested_vnd": amount, "idempotency_key": idem_key}),
                )
                try:
                    res = await _invoke_mcp_backend(
                        "create_credit_request",
                        {
                            "account_id": clean_account,
                            "requested_vnd": amount,
                            "reason": clean_reason,
                            "idempotency_key": idem_key,
                        },
                        approver_role,
                        approver_jwt,
                        tp,
                    )
                    tracker.record_call("create_credit_request")
                    TOOL_CALLS_TOTAL.labels(tool="create_credit_request").inc()
                    out_str = json.dumps(res, ensure_ascii=False)
                    span.set_attribute("langfuse.observation.output", out_str[:2000])
                    return out_str
                except PermissionError as exc:
                    tracker.record_denied("create_credit_request")
                    TOOL_DENIED_TOTAL.labels(tool="create_credit_request", role=approver_role).inc()
                    return f"TỪ CHỐI (403): {exc}"
                except Exception as exc:
                    span.set_attribute("error", True)
                    return f"LỖI GHI ERP (create_credit_request): {exc}"

        credit_tool = StructuredTool.from_function(
            coroutine=_hitl_create_credit_request,
            name="create_credit_request",
            description=(
                "Tạo yêu cầu nâng hạn mức tín dụng mới vào ERP (có bước tạm dừng chờ người duyệt và idempotency). "
                "CHỈ gọi khi người dùng nêu rõ mã khách C-<số>, số tiền > 0 và lý do."
            ),
            args_schema=CreateCreditRequestInput,
        )

    # Sandbox run_python
    if not is_tool_allowed("run_python", role):
        sandbox_tool = make_denied_tool("run_python", "Chạy mã Python trong sandbox cách ly không mạng.", RunPythonInput)
    else:
        async def _run_python(code: str) -> str:
            with TRACER.start_as_current_span("TOOL:run_python") as span:
                span.set_attribute("langfuse.session.id", thread_key)
                span.set_attribute("tool.name", "run_python")
                try:
                    res = await _invoke_sandbox(code)
                    tracker.record_call("run_python")
                    TOOL_CALLS_TOTAL.labels(tool="run_python").inc()
                    out_str = json.dumps(res, ensure_ascii=False)
                    span.set_attribute("langfuse.observation.output", out_str[:2000])
                    return out_str
                except Exception as exc:
                    span.set_attribute("error", True)
                    return f"LỖI SANDBOX: {exc}"

        sandbox_tool = StructuredTool.from_function(
            coroutine=_run_python,
            name="run_python",
            description=(
                "Thực thi mã Python trong container sandbox không mạng, hệ thống tệp chỉ đọc. "
                "Dùng cho tính toán toán học, đếm số nguyên tố, thống kê. Luôn báo đúng kết quả, runtime và lỗi thật nếu có."
            ),
            args_schema=RunPythonInput,
        )

    # A2A ask_research_agent
    if not is_tool_allowed("ask_research_agent", role):
        research_tool = make_denied_tool(
            "ask_research_agent",
            "Gửi câu hỏi nghiên cứu chính sách sang research-agent qua giao thức A2A (chỉ analyst/admin).",
            AskResearchAgentInput,
        )
    else:
        async def _ask_research(question: str) -> str:
            with TRACER.start_as_current_span("TOOL:ask_research_agent") as span:
                span.set_attribute("langfuse.session.id", thread_key)
                span.set_attribute("tool.name", "ask_research_agent")
                span.set_attribute("langfuse.observation.input", redact_secrets(question))
                try:
                    res = await _invoke_research_agent(question)
                    tracker.record_call("ask_research_agent")
                    TOOL_CALLS_TOTAL.labels(tool="ask_research_agent").inc()
                    out_str = json.dumps(res, ensure_ascii=False)
                    span.set_attribute("langfuse.observation.output", redact_secrets(out_str[:2000]))
                    return out_str
                except Exception as exc:
                    span.set_attribute("error", True)
                    return f"LỖI RESEARCH AGENT (A2A): {exc}"

        research_tool = StructuredTool.from_function(
            coroutine=_ask_research,
            name="ask_research_agent",
            description=(
                "Chuyển câu hỏi nghiên cứu chính sách nội bộ sang Research Agent qua giao thức A2A "
                "để tra cứu và tổng hợp có trích dẫn [DOC-...]. Không ghi dữ liệu ERP."
            ),
            args_schema=AskResearchAgentInput,
        )

    return [
        make_mcp_tool("describe_dataset", "Mô tả schema dữ liệu CRM/ERP/Gold và phiên bản Gold.", DescribeDatasetInput),
        make_mcp_tool("read_crm", "Tra cứu khách hàng trong crm.accounts (tên, vùng, phân khúc, hạn mức).", ReadCrmInput),
        make_mcp_tool("read_erp", "Tra cứu đơn hàng (orders) hoặc yêu cầu hạn mức (credit_requests) trong ERP (chỉ analyst/admin).", ReadErpInput),
        make_mcp_tool("query_gold", "Truy vấn tầng Lakehouse Gold (account_facts hoặc region_summary) kèm gold_version.", QueryGoldInput),
        make_mcp_tool("get_lineage", "Xem lịch sử OpenLineage và phiên bản Gold hiện tại.", GetLineageInput),
        make_mcp_tool("search_documents", "Tìm kiếm ngữ nghĩa trong tài liệu chính sách nội bộ (Qdrant lọc theo vai trò).", SearchDocumentsInput),
        make_mcp_tool("get_document", "Đọc chi tiết một tài liệu chính sách theo doc_id (vd. DOC-CREDIT-01).", GetDocumentInput),
        credit_tool,
        sandbox_tool,
        research_tool,
    ]


def _build_agent(
    checkpointer: AsyncPostgresSaver,
    tools: list[StructuredTool],
    traceparent: str,
    thread_key: str = "",
):
    extra_body: dict[str, Any] = {}
    if LLM_REASONING_EFFORT:
        extra_body["reasoning_effort"] = LLM_REASONING_EFFORT
    parts = traceparent.split("-")
    if len(parts) == 4:
        extra_body["metadata"] = {
            "trace_id": parts[1],
            "parent_observation_id": parts[2],
            "session_id": thread_key,
        }
    async_client = httpx.AsyncClient(transport=ThoughtSignatureTransport(), timeout=90.0)
    llm = ChatOpenAI(
        model="llm",
        api_key=LITELLM_API_KEY,
        base_url=f"{LITELLM_URL}/v1",
        temperature=0,
        max_tokens=LLM_MAX_TOKENS,
        default_headers={"traceparent": traceparent},
        extra_body=extra_body or None,
        http_async_client=async_client,
    )
    if _USE_CREATE_AGENT_V1:
        return _create_agent_fn(
            model=llm,
            tools=tools,
            system_prompt=SYSTEM_PROMPT,
            checkpointer=checkpointer,
        )
    return _create_agent_fn(
        model=llm,
        tools=tools,
        prompt=SYSTEM_PROMPT,
        checkpointer=checkpointer,
    )


def _extract_text_content(content: Any) -> str:
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict) and item.get("type") == "text":
                parts.append(str(item.get("text", "")))
        return "\n".join(parts).strip()
    return str(content or "").strip()


def _extract_interrupt_payload(state: Any) -> dict[str, Any] | None:
    tasks = getattr(state, "tasks", None) or []
    for t in tasks:
        interrupts = getattr(t, "interrupts", None) or []
        if interrupts:
            val = getattr(interrupts[0], "value", interrupts[0])
            if isinstance(val, dict):
                return val
            return {"message": str(val)}
    return None


# ---------------- FastAPI App & Lifespan ----------------

CHECKPOINTER: AsyncPostgresSaver | None = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global CHECKPOINTER
    if AGENT_DATABASE_URL:
        async with AsyncPostgresSaver.from_conn_string(AGENT_DATABASE_URL) as cp:
            await cp.setup()
            CHECKPOINTER = cp
            log.info("AsyncPostgresSaver checkpointer initialized")
            yield
            CHECKPOINTER = None
    else:
        log.warning("AGENT_DATABASE_URL not set; running without Postgres checkpointer")
        yield


app = FastAPI(title="Day 28 Agent API", version="1.0.0", lifespan=lifespan)


# ---------------- Request / Response Models ----------------

class LoginRequest(BaseModel):
    username: str
    password: str


class ChatRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=4000)
    thread_id: str | None = None


class ResumeRequest(BaseModel):
    thread_id: str = Field(..., min_length=1, max_length=128)
    approve: bool


class DirectToolCallRequest(BaseModel):
    tool: str
    args: dict[str, Any] = Field(default_factory=dict)


# ---------------- Auth Dependency ----------------

def get_current_user(authorization: str | None = Header(default=None)) -> tuple[dict[str, Any], str]:
    try:
        token = extract_bearer_token(authorization)
        claims = verify_token(token, JWT_SECRET)
        return claims, token
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message)


# ---------------- Endpoints ----------------

@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/auth/login")
def login(req: LoginRequest) -> dict[str, str]:
    users = {
        "analyst": (ANALYST_PASSWORD, "analyst"),
        "viewer": (VIEWER_PASSWORD, "viewer"),
    }
    if ADMIN_PASSWORD:
        users["admin"] = (ADMIN_PASSWORD, "admin")

    entry = users.get(req.username)
    if entry is None or not entry[0] or not hmac.compare_digest(req.password, entry[0]):
        raise HTTPException(status_code=401, detail="Invalid username or password")

    role = entry[1]
    token = issue_token(sub=req.username, role=role, secret=JWT_SECRET, ttl_seconds=7200)
    return {"access_token": token, "token_type": "bearer", "role": role}


@app.get("/sandbox/probe")
async def sandbox_probe(user=Depends(get_current_user)) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(
            f"{SANDBOX_URL}/probe",
            headers={"Authorization": f"Bearer {SANDBOX_TOKEN}"},
        )
        resp.raise_for_status()
        data = resp.json()
    return {"kernel": data.get("kernel", "unknown"), "runtime": data.get("runtime", "unknown")}


@app.get("/threads/{thread_id}")
async def get_thread(thread_id: str, user=Depends(get_current_user)) -> dict[str, Any]:
    claims, _ = user
    if CHECKPOINTER is None:
        raise HTTPException(status_code=503, detail="Checkpointer unavailable")

    thread_key = f"{claims['sub']}:{thread_id}"
    tup = await CHECKPOINTER.aget_tuple({"configurable": {"thread_id": thread_key}})
    if tup is None:
        raise HTTPException(status_code=404, detail="Thread not found")

    checkpoint = tup.checkpoint or {}
    channel_values = checkpoint.get("channel_values") or {}
    raw_messages = channel_values.get("messages") or []
    last_preview = []
    for msg in raw_messages[-6:]:
        mtype = getattr(msg, "type", msg.__class__.__name__)
        content = _extract_text_content(getattr(msg, "content", ""))
        last_preview.append({"type": mtype, "content": redact_secrets(content)[:300]})

    return {
        "thread_id": thread_id,
        "messages": len(raw_messages),
        "checkpoint_id": checkpoint.get("id", ""),
        "last": last_preview,
    }


@app.post("/tools/call")
async def direct_tool_call(req: DirectToolCallRequest, user=Depends(get_current_user)) -> dict[str, Any]:
    claims, user_jwt = user
    role = claims["role"]
    short = normalize_tool_name(req.tool)

    if short not in TOOL_ROLES:
        raise HTTPException(status_code=404, detail=f"Unknown tool: {req.tool}")

    if not is_tool_allowed(short, role):
        TOOL_DENIED_TOTAL.labels(tool=short, role=role).inc()
        raise HTTPException(status_code=403, detail=f"Role '{role}' is not permitted to call '{short}'")

    tp = _current_traceparent()
    try:
        if short in TOOL_SERVER_MAP:
            res = await _invoke_mcp_backend(short, req.args, role, user_jwt, tp)
        elif short == "run_python":
            res = await _invoke_sandbox(str(req.args.get("code", "")))
        elif short == "ask_research_agent":
            res = await _invoke_research_agent(str(req.args.get("question", "")))
        else:
            raise HTTPException(status_code=404, detail=f"Unknown tool: {short}")
        TOOL_CALLS_TOTAL.labels(tool=short).inc()
        return {"tool": short, "result": res}
    except PermissionError as exc:
        TOOL_DENIED_TOTAL.labels(tool=short, role=role).inc()
        raise HTTPException(status_code=403, detail=str(exc))
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


async def _run_agent_turn(
    claims: dict[str, Any],
    user_jwt: str,
    thread_id: str,
    invoke_input: Any,
    trace_input_label: str,
) -> dict[str, Any]:
    if CHECKPOINTER is None:
        raise HTTPException(status_code=503, detail="Postgres checkpointer not ready")

    sub = claims["sub"]
    role = claims["role"]
    thread_key = f"{sub}:{thread_id}"
    tracker = TurnTracker(session_id=thread_key)
    started = time.perf_counter()

    with TRACER.start_as_current_span("agent-chat") as root_span:
        root_span.set_attribute("langfuse.trace.name", "agent-chat")
        root_span.set_attribute("langfuse.session.id", thread_key)
        root_span.set_attribute("session.id", thread_key)
        root_span.set_attribute("langfuse.user.id", sub)
        root_span.set_attribute("user.id", sub)
        root_span.set_attribute("user.role", role)
        root_span.set_attribute("langfuse.observation.input", redact_secrets(trace_input_label)[:1000])

        try:
            with TRACER.start_as_current_span("CHAT") as chat_span:
                chat_span.set_attribute("langfuse.session.id", thread_key)
                tp = _current_traceparent()
                tools = _build_tools(claims, user_jwt, thread_key, tracker)
                agent = _build_agent(CHECKPOINTER, tools, traceparent=tp, thread_key=thread_key)
                config = {"configurable": {"thread_id": thread_key}}

                result = await agent.ainvoke(invoke_input, config=config)
                state = await agent.aget_state(config)

                intr = _extract_interrupt_payload(state)
                if intr is not None:
                    CHATS_TOTAL.labels(outcome="approval_required").inc()
                    CHAT_SECONDS.observe(time.perf_counter() - started)
                    answer = intr.get("message") or "Yêu cầu đang chờ người có thẩm quyền phê duyệt."
                    root_span.set_attribute("chat.status", "approval_required")
                    root_span.set_attribute("langfuse.observation.output", answer[:1000])
                    return {
                        "thread_id": thread_id,
                        "status": "approval_required",
                        "answer": answer,
                        "tool_calls": tracker.tool_calls,
                        "denied_tools": tracker.denied_tools,
                        "interrupt": {
                            "action": intr.get("action", "create_credit_request"),
                            "account_id": intr.get("account_id"),
                            "requested_vnd": intr.get("requested_vnd"),
                            "reason": intr.get("reason"),
                            "message": answer,
                        },
                    }

                messages = result.get("messages", []) if isinstance(result, dict) else []
                answer = ""
                for msg in reversed(messages):
                    if isinstance(msg, AIMessage):
                        text = _extract_text_content(msg.content)
                        if text:
                            answer = text
                            break

                # Empty-content recovery (e.g., reasoning model exhausted tokens before final text)
                if not answer:
                    log.warning("Empty final answer on thread %s; issuing one synthesis nudge", thread_key)
                    retry_res = await agent.ainvoke(
                        {
                            "messages": [
                                HumanMessage(
                                    content="Hãy tổng hợp câu trả lời đầy đủ bằng tiếng Việt dựa trên kết quả các công cụ ở trên."
                                )
                            ]
                        },
                        config=config,
                    )
                    for msg in reversed(retry_res.get("messages", [])):
                        if isinstance(msg, AIMessage):
                            text = _extract_text_content(msg.content)
                            if text:
                                answer = text
                                break

                if not answer:
                    answer = "Xin lỗi, tôi chưa thể tổng hợp câu trả lời lúc này. Vui lòng thử lại."

                chat_span.set_attribute("langfuse.observation.output", redact_secrets(answer)[:1000])

            CHATS_TOTAL.labels(outcome="done").inc()
            CHAT_SECONDS.observe(time.perf_counter() - started)
            root_span.set_attribute("chat.status", "done")
            root_span.set_attribute("langfuse.observation.output", redact_secrets(answer)[:1000])
            return {
                "thread_id": thread_id,
                "status": "done",
                "answer": answer,
                "tool_calls": tracker.tool_calls,
                "denied_tools": tracker.denied_tools,
            }
        except HTTPException:
            raise
        except Exception as exc:
            CHATS_TOTAL.labels(outcome="error").inc()
            CHAT_SECONDS.observe(time.perf_counter() - started)
            root_span.set_attribute("error", True)
            log.exception("Agent chat error on thread %s", thread_key)
            raise HTTPException(status_code=500, detail=f"Agent execution failed: {redact_secrets(str(exc))}")


@app.post("/chat")
async def chat(req: ChatRequest, user=Depends(get_current_user)) -> dict[str, Any]:
    claims, user_jwt = user
    thread_id = req.thread_id or f"t-{uuid.uuid4().hex[:12]}"
    return await _run_agent_turn(
        claims=claims,
        user_jwt=user_jwt,
        thread_id=thread_id,
        invoke_input={"messages": [HumanMessage(content=req.message)]},
        trace_input_label=req.message,
    )


@app.post("/chat/resume")
async def chat_resume(req: ResumeRequest, user=Depends(get_current_user)) -> dict[str, Any]:
    claims, user_jwt = user
    role = claims["role"]
    if role not in ("analyst", "admin"):
        TOOL_DENIED_TOTAL.labels(tool="create_credit_request", role=role).inc()
        raise HTTPException(status_code=403, detail="Chỉ analyst hoặc admin mới có quyền duyệt yêu cầu")

    # Verify thread belongs to caller (or allow analyst/admin resuming their own interrupted thread)
    thread_key = f"{claims['sub']}:{req.thread_id}"
    if CHECKPOINTER is not None:
        tup = await CHECKPOINTER.aget_tuple({"configurable": {"thread_id": thread_key}})
        if tup is None:
            raise HTTPException(status_code=404, detail="Interrupted thread not found for this user")

    return await _run_agent_turn(
        claims=claims,
        user_jwt=user_jwt,
        thread_id=req.thread_id,
        invoke_input=Command(
            resume={
                "approved": bool(req.approve),
                "by": claims["sub"],
                "role": role,
                "approver_jwt": user_jwt,
            }
        ),
        trace_input_label=f"resume(approve={req.approve})",
    )
