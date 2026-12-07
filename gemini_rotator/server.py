"""
gemini_rotator.server — a local HTTP proxy in front of the rotator (stdlib only).

    gemini-rotator serve --port 8080 --token s3cret

Any app, in any language, can then call one endpoint and never touch an API key:

    curl localhost:8080/v1/generate \\
      -H "Authorization: Bearer s3cret" -H "Content-Type: application/json" \\
      -d '{"prompt": "Say hi", "models": ["gemini-2.5-pro", "gemini-2.5-flash"]}'

Endpoints
---------
POST /v1/generate   {prompt, model|models, max_tokens, temperature, system, priority, stream}
                    -> JSON, or Server-Sent Events when "stream": true
GET  /status        per-key status (JSON)
GET  /metrics       Prometheus metrics
GET  /health        200 if at least one key can serve, else 503  (never needs auth)

Binds to 127.0.0.1 by default. If you expose it beyond localhost, set --token
and put it behind TLS.
"""

from __future__ import annotations

import hmac
import json
import logging
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional

from gemini_rotator.metrics import render_prometheus
from gemini_rotator.models import AllKeysExhausted, Priority

logger = logging.getLogger(__name__)

MAX_BODY_BYTES = 1_000_000
_PRIORITIES = {"high": Priority.HIGH, "normal": Priority.NORMAL, "low": Priority.LOW}


def _parse_request(body: dict) -> tuple:
    """Validate a /v1/generate body → (prompt, kwargs, stream). Raises ValueError."""
    prompt = body.get("prompt")
    if isinstance(prompt, str):
        if not prompt.strip():
            raise ValueError("'prompt' must not be empty")
    elif not (isinstance(prompt, list) and prompt and all(isinstance(p, str) for p in prompt)):
        raise ValueError("'prompt' must be a string or a list of strings")

    kwargs: dict = {}
    if "model" in body:
        if not isinstance(body["model"], str):
            raise ValueError("'model' must be a string")
        kwargs["model"] = body["model"]
    if "models" in body:
        m = body["models"]
        if not (isinstance(m, list) and m and all(isinstance(x, str) for x in m)):
            raise ValueError("'models' must be a non-empty list of strings")
        kwargs["models"] = m
    if "max_tokens" in body:
        mt = body["max_tokens"]
        if not isinstance(mt, int) or isinstance(mt, bool) or not 1 <= mt <= 65_536:
            raise ValueError("'max_tokens' must be an integer between 1 and 65536")
        kwargs["max_tokens"] = mt
    if body.get("temperature") is not None:
        t = body["temperature"]
        if not isinstance(t, (int, float)) or isinstance(t, bool) or not 0 <= t <= 2:
            raise ValueError("'temperature' must be a number between 0 and 2")
        kwargs["temperature"] = float(t)
    if body.get("system") is not None:
        if not isinstance(body["system"], str):
            raise ValueError("'system' must be a string")
        kwargs["system"] = body["system"]
    if "priority" in body:
        p = body["priority"]
        if isinstance(p, str) and p.lower() in _PRIORITIES:
            kwargs["priority"] = _PRIORITIES[p.lower()]
        elif isinstance(p, int) and not isinstance(p, bool):
            kwargs["priority"] = p
        else:
            raise ValueError("'priority' must be 'high', 'normal', 'low' or an integer")
    return prompt, kwargs, bool(body.get("stream", False))


def make_server(rotator, host: str = "127.0.0.1", port: int = 8080,
                token: Optional[str] = None) -> ThreadingHTTPServer:
    """Build (but don't start) the proxy server. ``port=0`` picks a free port."""

    class Handler(BaseHTTPRequestHandler):
        server_version = "gemini-rotator"
        sys_version    = ""

        def log_message(self, fmt, *args):          # route access logs through logging
            logger.info("%s - %s", self.address_string(), fmt % args)

        # ── plumbing ──
        def _send(self, status: int, payload, content_type: str = "application/json",
                  headers: Optional[dict] = None) -> None:
            body = payload if isinstance(payload, bytes) else (
                payload.encode() if isinstance(payload, str) else json.dumps(payload).encode())
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _error(self, status: int, message: str, headers: Optional[dict] = None) -> None:
            self._send(status, {"error": message}, headers=headers)

        def _authorized(self) -> bool:
            if not token:
                return True
            supplied = self.headers.get("Authorization", "")
            return hmac.compare_digest(supplied.encode(), f"Bearer {token}".encode())

        # ── routes ──
        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path == "/health":
                # Healthy = at least one key isn't suspended. Rate-limited keys recover on
                # their own, so cooling alone must not make orchestrators restart us.
                healthy = rotator.time_until_available() is not None
                self._send(200 if healthy else 503,
                           {"status": "ok" if healthy else "unavailable", "summary": rotator.summary()})
                return
            if not self._authorized():
                return self._error(401, "unauthorized", {"WWW-Authenticate": "Bearer"})
            if path == "/status":
                self._send(200, {"summary": rotator.summary(), "queue_depth": rotator.queue_depth,
                                 "keys": [s.to_dict() for s in rotator.status()]})
            elif path == "/metrics":
                self._send(200, render_prometheus(rotator),
                           "text/plain; version=0.0.4; charset=utf-8")
            else:
                self._error(404, "not found")

        def do_POST(self) -> None:
            if self.path.split("?", 1)[0] != "/v1/generate":
                return self._error(404, "not found")
            if not self._authorized():
                return self._error(401, "unauthorized", {"WWW-Authenticate": "Bearer"})
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > MAX_BODY_BYTES:
                    return self._error(413 if length > MAX_BODY_BYTES else 400,
                                       "body must be between 1 byte and 1 MB")
                body = json.loads(self.rfile.read(length))
                if not isinstance(body, dict):
                    raise ValueError("body must be a JSON object")
                prompt, kwargs, stream = _parse_request(body)
            except (ValueError, json.JSONDecodeError) as exc:
                return self._error(400, str(exc))

            try:
                if stream:
                    self._stream(prompt, kwargs)
                else:
                    r = rotator.execute_ex_sync(prompt, **kwargs)
                    self._send(200, {
                        "text": r.text, "model": r.model, "key": r.key,
                        "attempts": r.attempts, "latency_ms": round(r.latency * 1000, 1),
                        "usage": {"input_tokens": r.input_tokens, "output_tokens": r.output_tokens}})
            except AllKeysExhausted as exc:
                self._error(503, str(exc), {"Retry-After": "5"})
            except (BrokenPipeError, ConnectionResetError):
                logger.info("client disconnected")
            except Exception as exc:
                logger.exception("generate failed")
                self._error(502, f"upstream error: {type(exc).__name__}: {exc}")

        def _stream(self, prompt, kwargs) -> None:
            chunks = rotator.execute_stream_sync(prompt, **kwargs)
            try:
                first = next(chunks, None)         # fail with a proper status before headers go out
            except AllKeysExhausted as exc:
                return self._error(503, str(exc), {"Retry-After": "5"})
            except Exception as exc:
                return self._error(502, f"upstream error: {type(exc).__name__}: {exc}")

            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()

            def emit(obj) -> None:
                self.wfile.write(f"data: {obj if isinstance(obj, str) else json.dumps(obj)}\n\n".encode())
                self.wfile.flush()

            try:
                if first is not None:
                    emit({"text": getattr(first, "text", None) or ""})
                    for chunk in chunks:
                        emit({"text": getattr(chunk, "text", None) or ""})
                emit("[DONE]")
            except (BrokenPipeError, ConnectionResetError):
                logger.info("client disconnected mid-stream")
            except Exception as exc:               # headers are already sent: report in-band
                logger.exception("stream failed")
                try:
                    emit({"error": f"{type(exc).__name__}: {exc}"})
                except Exception:
                    pass
            finally:
                chunks.close()                     # stops the upstream stream, frees the key

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    return server
