"""
gemini_rotator.metrics — Prometheus text exposition (no client library needed).

    from gemini_rotator import render_prometheus
    body = render_prometheus(rotator)          # serve at /metrics from any framework

or run ``gemini-rotator serve`` which exposes it at ``/metrics``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Dict, List

from gemini_rotator.models import KeyState

if TYPE_CHECKING:  # pragma: no cover
    from gemini_rotator.rotator import GeminiAPIRotator


def _esc(v: object) -> str:
    return str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _labels(**kw: object) -> str:
    return "{" + ",".join(f'{k}="{_esc(v)}"' for k, v in kw.items()) + "}" if kw else ""


class _Registry:
    def __init__(self) -> None:
        self._order: List[str] = []
        self._meta:  Dict[str, tuple] = {}
        self._rows:  Dict[str, List[str]] = {}

    def add(self, name: str, mtype: str, help_: str, value: float, **labels: object) -> None:
        if name not in self._meta:
            self._order.append(name)
            self._meta[name] = (mtype, help_)
            self._rows[name] = []
        self._rows[name].append(f"{name}{_labels(**labels)} {value:g}")

    def render(self) -> str:
        out: List[str] = []
        for name in self._order:
            mtype, help_ = self._meta[name]
            out += [f"# HELP {name} {help_}", f"# TYPE {name} {mtype}", *self._rows[name]]
        return "\n".join(out) + "\n"


def render_prometheus(rotator: "GeminiAPIRotator") -> str:
    """Render the rotator's current state in Prometheus text format (version 0.0.4)."""
    reg      = _Registry()
    statuses = rotator.status()

    for state in KeyState:
        reg.add("gemini_rotator_keys", "gauge", "Number of keys by state.",
                sum(1 for s in statuses if s.state is state), state=state.value)
    reg.add("gemini_rotator_queue_depth", "gauge",
            "Requests currently waiting for a free key.", rotator.queue_depth)

    for s in statuses:
        k = s.masked
        reg.add("gemini_rotator_key_state", "gauge",
                "1 for the key's current state.", 1, key=k, state=s.state.value)
        reg.add("gemini_rotator_key_inflight", "gauge", "In-flight requests.", s.inflight, key=k)
        reg.add("gemini_rotator_key_rpm_used", "gauge",
                "Requests in the current rolling minute.", s.rpm_used, key=k)
        reg.add("gemini_rotator_key_cooldown_seconds", "gauge",
                "Seconds left in the key-wide cooldown.", s.cooldown_remaining, key=k)

        st = s.stats
        for outcome, value in (("success", st.total_success), ("rate_limit", st.total_rate_limit),
                               ("suspended", st.total_suspended), ("transient", st.total_transient),
                               ("error", st.total_error)):
            reg.add("gemini_rotator_requests_total", "counter",
                    "Requests by outcome.", value, key=k, outcome=outcome)
        reg.add("gemini_rotator_latency_seconds_sum", "counter",
                "Total latency of successful requests.", st.latency_sum, key=k)
        reg.add("gemini_rotator_latency_seconds_count", "counter",
                "Successful requests with a latency measurement.", st.latency_count, key=k)
        reg.add("gemini_rotator_tokens_total", "counter", "Tokens used.",
                st.total_input_tokens, key=k, direction="input")
        reg.add("gemini_rotator_tokens_total", "counter", "Tokens used.",
                st.total_output_tokens, key=k, direction="output")

        for model, u in s.models.items():
            reg.add("gemini_rotator_model_rpm_used", "gauge",
                    "Per-model requests in the rolling minute.", u["rpm_used"], key=k, model=model)
            reg.add("gemini_rotator_model_tpm_used", "gauge",
                    "Per-model tokens in the rolling minute.", u["tpm_used"], key=k, model=model)
            reg.add("gemini_rotator_model_daily_requests", "gauge",
                    "Per-model requests today (Pacific day).", u["rpd_used"], key=k, model=model)
            reg.add("gemini_rotator_model_cooldown_seconds", "gauge",
                    "Seconds left in the per-model cooldown.", u["cooldown_remaining"], key=k, model=model)

    return reg.render()
