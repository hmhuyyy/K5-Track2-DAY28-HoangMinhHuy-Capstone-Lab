"""MCP Streamable HTTP ASGI auth middleware and lightweight MCP JSON-RPC HTTP client."""

from __future__ import annotations

import contextvars
import json
import uuid
from typing import Any

import httpx

from services.shared.auth import (
    AuthError,
    ForbiddenError,
    extract_bearer_token,
    require_tool_permission,
    verify_token,
)

CURRENT_AUTH_HEADER: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "current_auth_header", default=None
)
CURRENT_TRACEPARENT: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "current_traceparent", default=None
)


class AuthContextMiddleware:
    """ASGI middleware capturing Authorization & traceparent headers into ContextVars per request."""

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope.get("type") == "http":
            headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", [])}
            auth_val = headers.get("authorization")
            tp_val = headers.get("traceparent")
            t1 = CURRENT_AUTH_HEADER.set(auth_val)
            t2 = CURRENT_TRACEPARENT.set(tp_val)
            try:
                await self.app(scope, receive, send)
            finally:
                CURRENT_AUTH_HEADER.reset(t1)
                CURRENT_TRACEPARENT.reset(t2)
        else:
            await self.app(scope, receive, send)


def authorize_mcp_tool(
    tool_name: str,
    jwt_secret: str,
    denied_counter: Any = None,
    auth_header_override: str | None = None,
) -> dict[str, Any]:
    """Verify JWT from incoming MCP request header and enforce TOOL_ROLES RBAC."""
    auth_header = auth_header_override if auth_header_override is not None else CURRENT_AUTH_HEADER.get()
    try:
        token = extract_bearer_token(auth_header)
        claims = verify_token(token, jwt_secret)
    except AuthError as exc:
        if denied_counter is not None:
            denied_counter.labels(tool=tool_name, role="anonymous").inc()
        raise PermissionError(f"UNAUTHORIZED: {exc.message}") from exc

    role = claims["role"]
    try:
        require_tool_permission(tool_name, role)
    except ForbiddenError as exc:
        if denied_counter is not None:
            denied_counter.labels(tool=tool_name, role=role).inc()
        raise PermissionError(f"FORBIDDEN: {exc.message}") from exc

    return claims


def _parse_mcp_http_response(resp: httpx.Response) -> dict[str, Any]:
    """Parse either JSON or SSE (`data: {...}`) response returned by Streamable HTTP MCP."""
    ctype = (resp.headers.get("content-type") or "").lower()
    text = resp.text.strip()
    if "text/event-stream" in ctype or text.startswith("event:") or text.startswith("data:"):
        last_obj: dict[str, Any] = {}
        for line in text.splitlines():
            if line.startswith("data:"):
                raw = line.removeprefix("data:").strip()
                if raw:
                    try:
                        last_obj = json.loads(raw)
                    except json.JSONDecodeError:
                        continue
        return last_obj
    if not text:
        return {}
    return resp.json()


def _extract_mcp_tool_result(rpc_payload: dict[str, Any]) -> Any:
    if "error" in rpc_payload and rpc_payload["error"]:
        err = rpc_payload["error"]
        msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
        if "FORBIDDEN" in msg or "UNAUTHORIZED" in msg or "403" in msg:
            raise PermissionError(msg)
        raise RuntimeError(msg)

    result = rpc_payload.get("result", {})
    if isinstance(result, dict) and result.get("isError"):
        parts = result.get("content", [])
        msg = " ".join(p.get("text", "") for p in parts if isinstance(p, dict)).strip() or str(result)
        if "FORBIDDEN" in msg or "UNAUTHORIZED" in msg:
            raise PermissionError(msg)
        raise RuntimeError(msg)

    if isinstance(result, dict):
        if "structuredContent" in result and result["structuredContent"] is not None:
            sc = result["structuredContent"]
            if isinstance(sc, dict) and "result" in sc and len(sc) == 1:
                return sc["result"]
            return sc
        content = result.get("content", [])
        if isinstance(content, list) and content:
            texts = [c.get("text", "") for c in content if isinstance(c, dict) and "text" in c]
            joined = "\n".join(texts).strip()
            try:
                return json.loads(joined)
            except Exception:
                return joined
    return result


async def mcp_rpc_call(
    url: str,
    method: str,
    params: dict[str, Any] | None,
    headers: dict[str, str],
    timeout: float = 30.0,
) -> dict[str, Any]:
    """Execute an MCP Streamable HTTP JSON-RPC call (handles stateless & stateful session init)."""
    base_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
        **headers,
    }
    async with httpx.AsyncClient(timeout=timeout) as client:
        # Try direct call first (works for stateless_http=True servers)
        body = {
            "jsonrpc": "2.0",
            "id": uuid.uuid4().hex[:12],
            "method": method,
            "params": params or {},
        }
        resp = await client.post(url, headers=base_headers, json=body)
        if resp.status_code in (401, 403):
            raise PermissionError(f"HTTP {resp.status_code}: {resp.text[:300]}")

        # If server requires MCP initialize handshake (session header)
        if resp.status_code in (400, 404) or (
            resp.status_code == 200 and "session" in resp.text.lower() and "error" in resp.text.lower()
        ):
            init_body = {
                "jsonrpc": "2.0",
                "id": "init-1",
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "day28-client", "version": "1.0.0"},
                },
            }
            init_resp = await client.post(url, headers=base_headers, json=init_body)
            if init_resp.status_code in (401, 403):
                raise PermissionError(f"HTTP {init_resp.status_code}: {init_resp.text[:300]}")
            init_resp.raise_for_status()
            sid = init_resp.headers.get("mcp-session-id")
            if sid:
                base_headers["Mcp-Session-Id"] = sid
                # Send initialized notification
                await client.post(
                    url,
                    headers=base_headers,
                    json={"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}},
                )
            resp = await client.post(url, headers=base_headers, json=body)
            if resp.status_code in (401, 403):
                raise PermissionError(f"HTTP {resp.status_code}: {resp.text[:300]}")

        resp.raise_for_status()
        return _parse_mcp_http_response(resp)


async def list_mcp_tools(url: str, headers: dict[str, str], timeout: float = 20.0) -> list[dict[str, Any]]:
    payload = await mcp_rpc_call(url, "tools/list", {}, headers=headers, timeout=timeout)
    return payload.get("result", {}).get("tools", [])


async def call_mcp_tool(
    url: str,
    tool_name: str,
    arguments: dict[str, Any],
    headers: dict[str, str],
    timeout: float = 30.0,
) -> Any:
    payload = await mcp_rpc_call(
        url,
        "tools/call",
        {"name": tool_name, "arguments": arguments},
        headers=headers,
        timeout=timeout,
    )
    return _extract_mcp_tool_result(payload)
