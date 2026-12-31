"""Small helpers for one-off Claude calls (wizard summaries, `etl pr` branch names, scripts).

The key is ANTHROPIC_API_KEY. Responses can begin with thinking blocks, so the answer is read
from the text blocks, and `max_tokens` leaves room for the thinking that counts toward it.
"""

from collections.abc import Iterator
from typing import Any, TypeVar

import anthropic
from anthropic.types.beta import BetaUsage
from pydantic import BaseModel

from etl import config

# What a failed call raises (network, auth, rate limit, server error), for callers that degrade gracefully.
APIError = anthropic.APIError

Answer = TypeVar("Answer", bound=BaseModel)


def has_api_key() -> bool:
    return bool(config.ANTHROPIC_API_KEY)


def text_of(message: anthropic.types.Message) -> str:
    """The answer in a response, skipping any thinking blocks before it."""
    return "".join(block.text for block in message.content if block.type == "text").strip()


def _request(model: str, system: str, user: str, max_tokens: int, effort: str | None) -> dict[str, Any]:
    return {
        "model": model,
        "max_tokens": max_tokens,
        "system": system,
        "messages": [{"role": "user", "content": user}],
        **({"output_config": {"effort": effort}} if effort else {}),
    }


class TextStream:
    """Stream a Claude answer as text chunks (e.g. into `st.write_stream`), then read its cost.

    Iterate it once; `usage`, `cost` and `summary` are filled in when the stream ends.
    """

    def __init__(self, model: str, system: str, user: str, max_tokens: int = 16000, effort: str | None = None):
        self._request = _request(model, system, user, max_tokens, effort)
        self.usage: anthropic.types.Usage | None = None

    def __iter__(self) -> Iterator[str]:
        client = anthropic.Anthropic(api_key=config.ANTHROPIC_API_KEY)
        with client.messages.stream(**self._request) as stream:
            yield from stream.text_stream
            self.usage = stream.get_final_message().usage

    @property
    def cost(self) -> float | None:
        """Cost in USD, or None before the stream ends or for a model genai-prices doesn't know."""
        return _cost(self._request["model"], self.usage) if self.usage is not None else None

    @property
    def summary(self) -> str:
        """One line with the cost and token counts, for showing under the answer."""
        cost_usd = self.cost
        cost = f"{cost_usd:.4f} USD" if cost_usd is not None else "unknown"
        tokens = f"{self.usage.input_tokens} in, {self.usage.output_tokens} out" if self.usage else "unknown"
        return f"Cost: {cost}. Tokens: {tokens}."


def _cost(model: str, usage: anthropic.types.Usage | BetaUsage) -> float | None:
    """Cost of a call in USD, or None for a model genai-prices doesn't know."""
    # Imported here: the pricing libraries are slow to load, and only this needs them.
    from apps.utils.llms.costs import estimate_llm_cost

    try:
        return estimate_llm_cost(
            f"anthropic:{model}", input_tokens=usage.input_tokens, output_tokens=usage.output_tokens
        )
    except LookupError:
        return None


def ask(model: str, system: str, user: str, max_tokens: int = 4000, effort: str | None = None) -> str:
    """A short, non-streamed answer."""
    client = anthropic.Anthropic(api_key=config.ANTHROPIC_API_KEY)
    return text_of(client.messages.create(**_request(model, system, user, max_tokens, effort)))


def ask_for(
    answer_type: type[Answer], model: str, system: str, user: str, max_tokens: int = 16000, effort: str | None = None
) -> tuple[Answer, float | None]:
    """An answer with the fields of a Pydantic model, and its cost in USD (None if it's unknown).

    For Opus or Sonnet 5.5 and later. Raises a RuntimeError if there's no complete answer.
    """
    client = anthropic.Anthropic(api_key=config.ANTHROPIC_API_KEY)
    request = _request(model, system, user, max_tokens, effort)
    answer_format = {"type": "json_schema", "schema": anthropic.transform_schema(answer_type)}
    request["output_config"] = {**request.get("output_config", {}), "format": answer_format}
    costs = []
    for _ in range(2):
        # The safeguards sometimes decline harmless questions, e.g. about diseases. Another model answers those then.
        message = client.beta.messages.create(**request, betas=["server-side-fallback-2026-07-01"], fallbacks="default")
        costs.append(_cost(message.model, message.usage))
        # Asking again is all there is to do if the answer didn't have the right fields
        if message.stop_reason != "schema_enforcement_failed":
            break
    if message.stop_reason != "end_turn":
        raise RuntimeError(f"The model gave no complete answer ({message.stop_reason}).")
    answer = next(block.text for block in reversed(message.content) if block.type == "text")
    return answer_type.model_validate_json(answer), None if None in costs else sum(costs)
