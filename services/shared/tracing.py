"""W3C traceparent helpers and secret redaction for logs and Langfuse traces."""

from __future__ import annotations

import logging
import re
import secrets

SECRET_PATTERNS = [
    re.compile(r"(Bearer\s+)[A-Za-z0-9._\-]{12,}", re.IGNORECASE),
    re.compile(r"\b(sk-[a-z]{2,4}-v1-[A-Za-z0-9_\-]{12,})"),
    re.compile(r"\b(sk-[a-z]{2,4}-[A-Za-z0-9_\-]{12,})"),
    re.compile(r"\b(sk-lf-[A-Za-z0-9_\-]{8,})"),
    re.compile(r"\b(pk-lf-[A-Za-z0-9_\-]{8,})"),
    re.compile(r"\b(sk-[A-Za-z0-9_\-]{16,})"),
    re.compile(r"(eyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,})"),
    re.compile(r"((?:password|secret|api_key|token)\s*[=:]\s*['\"]?)([^'\"\s,;}{]{6,})", re.IGNORECASE),
]


def redact_secrets(text: str) -> str:
    if not text:
        return text
    out = text
    out = SECRET_PATTERNS[0].sub(r"\1[REDACTED]", out)
    for pat in SECRET_PATTERNS[1:7]:
        out = pat.sub("[REDACTED]", out)
    out = SECRET_PATTERNS[7].sub(r"\1[REDACTED]", out)
    return out


class SecretRedactingFilter(logging.Filter):
    """Prevents secrets/JWTs/API keys from ever being emitted to container logs."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = redact_secrets(record.msg)
        if record.args:
            if isinstance(record.args, tuple):
                record.args = tuple(redact_secrets(a) if isinstance(a, str) else a for a in record.args)
            elif isinstance(record.args, dict):
                record.args = {
                    k: (redact_secrets(v) if isinstance(v, str) else v) for k, v in record.args.items()
                }
        return True


def install_secret_redaction() -> None:
    root_logger = logging.getLogger()
    f = SecretRedactingFilter()
    for h in root_logger.handlers:
        h.addFilter(f)
    root_logger.addFilter(f)


def make_traceparent(trace_id_hex: str | None = None, span_id_hex: str | None = None) -> tuple[str, str, str]:
    """Create a valid W3C traceparent header (`00-<32hex>-<16hex>-01`)."""
    tid = (trace_id_hex or secrets.token_hex(16)).lower().zfill(32)[:32]
    sid = (span_id_hex or secrets.token_hex(8)).lower().zfill(16)[:16]
    return f"00-{tid}-{sid}-01", tid, sid
