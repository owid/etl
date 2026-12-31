"""Tests for the helpers that call Claude, with a client that answers without calling it."""

from types import SimpleNamespace

import pytest
from pydantic import BaseModel

from apps.utils.llms import claude


class Capital(BaseModel):
    city: str


@pytest.fixture
def answers(monkeypatch) -> list[tuple[str, str]]:
    """What the client answers, in order: the reason why the model stopped, and its text."""
    answers: list[tuple[str, str]] = []

    def _create(**request):
        assert request["output_config"]["format"]["schema"]["required"] == ["city"]
        assert request["output_config"]["effort"] == "low"
        stop_reason, text = answers.pop(0)
        usage = SimpleNamespace(input_tokens=1_000_000, output_tokens=0)
        content = [SimpleNamespace(type="thinking"), SimpleNamespace(type="text", text=text)]
        return SimpleNamespace(stop_reason=stop_reason, content=content, model=request["model"], usage=usage)

    client = SimpleNamespace(beta=SimpleNamespace(messages=SimpleNamespace(create=_create)))
    monkeypatch.setattr(claude.anthropic, "Anthropic", lambda **kwargs: client)
    return answers


def _ask(model: str = "claude-opus-5-6"):
    return claude.ask_for(Capital, model, "You know capitals.", "France?", effort="low")


def test_answer_with_fields(answers):
    answers.append(("end_turn", '{"city": "Paris"}'))
    assert _ask() == (Capital(city="Paris"), 4.0)


def test_unknown_cost(answers):
    answers.append(("end_turn", '{"city": "Paris"}'))
    assert _ask("claude-from-the-future") == (Capital(city="Paris"), None)


def test_asks_again_if_the_fields_are_wrong(answers):
    answers += [("schema_enforcement_failed", '{"ci'), ("end_turn", '{"city": "Paris"}')]
    # Both answers cost something
    assert _ask() == (Capital(city="Paris"), 8.0)


@pytest.mark.parametrize("stop_reason", ["refusal", "max_tokens"])
def test_no_complete_answer(answers, stop_reason):
    answers.append((stop_reason, '{"ci'))
    with pytest.raises(RuntimeError, match=stop_reason):
        _ask()
