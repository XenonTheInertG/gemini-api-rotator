"""
examples/basic.py — the common cases in one file.

    pip install "gemini-rotator[genai]"
    GEMINI_API_KEYS="key1,key2" python examples/basic.py
"""

import asyncio, os, sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from gemini_rotator import GeminiAPIRotator, ModelLimits, Priority, RotatorConfig
from gemini_rotator.adapters import SQLiteAdapter

keys = [k.strip() for k in os.environ.get("GEMINI_API_KEYS", "").split(",") if k.strip()]
if not keys:
    sys.exit("Set GEMINI_API_KEYS=key1,key2 and re-run.")

rotator = GeminiAPIRotator(
    keys,
    db=SQLiteAdapter("example.db"),
    config=RotatorConfig(
        strategy="lowest_latency",
        model_limits={"gemini-2.5-pro": ModelLimits(rpm=5)},     # use the numbers from your AI Studio
    ),
)
CHAIN = ["gemini-2.5-pro", "gemini-2.5-flash"]                    # prefer Pro, fall back to Flash


async def main() -> None:
    r = await rotator.execute_ex("Reply with exactly three words.", models=CHAIN, priority=Priority.HIGH)
    print(f"{r.text!r} via {r.model} on {r.key} in {r.latency:.2f}s ({r.input_tokens}+{r.output_tokens} tokens)")

    print("\nstreaming: ", end="")
    async for chunk in rotator.execute_stream("Count to five.", models=CHAIN):
        print(chunk.text, end="", flush=True)

    answers = await rotator.execute_batch(["2+2?", "Capital of France?", "Name a colour."], concurrency=3)
    print("\n\nbatch:", [a.text.strip() if not isinstance(a, Exception) else f"ERR {a}" for a in answers])

    print("\n" + rotator.summary())
    for s in rotator.status():
        print(f"  {s.masked}  {s.state.value:<9} ok={s.stats.total_success} tokens={s.stats.total_input_tokens + s.stats.total_output_tokens}")


asyncio.run(main())

# No asyncio in your app? Same thing, blocking:
#   print(rotator.execute_sync("Hello").text)
