"""Tests for how a chart diff is laid out on the page."""

from streamlit.testing.v1 import AppTest


def _two_rows() -> None:
    """A page with a chart to review and a reviewed one, whose content is just a line of text."""
    from types import SimpleNamespace

    import streamlit as st
    from sqlalchemy import create_engine

    from apps.wizard.app_pages.chart_diff.chart_changes import ChartChanges
    from apps.wizard.app_pages.chart_diff.chart_diff_show import ChartDiffShow

    class Row(ChartDiffShow):
        box_label = property(lambda self: self.diff.slug)  # ty: ignore
        box_icon = property(lambda self: "✅" if self.diff.is_reviewed else "⏳")  # ty: ignore

        def _show(self) -> None:
            st.write(f"content of {self.diff.slug}")
            st.button("approve", key=f"approve-{self.diff.chart_id}", on_click=self._approve)

        def _approve(self) -> None:
            st.session_state[f"status-ctrl-{self.diff.chart_id}"] = "approved"
            self._push_status()

    def set_status(diff, session, status: str) -> None:
        diff.is_reviewed = status != "pending"

    if "diffs" not in st.session_state:
        st.session_state.diffs = [
            SimpleNamespace(chart_id=1, slug="pending-chart", is_reviewed=False, target_chart=None),
            SimpleNamespace(chart_id=2, slug="reviewed-chart", is_reviewed=True, target_chart=None),
        ]
        for diff in st.session_state.diffs:
            diff.set_status = lambda session, status, diff=diff: set_status(diff, session, status)
            diff._clean_cache = lambda: None

    engine = create_engine("sqlite://")
    for diff in st.session_state.diffs:
        Row(diff, ChartChanges(), engine, engine).show()


def _contents(at: AppTest) -> list[str]:
    return [m.value for m in at.markdown if m.value.startswith("content of")]


def test_only_open_rows_are_rendered():
    at = AppTest.from_function(_two_rows, default_timeout=30).run()
    assert not at.exception
    assert _contents(at) == ["content of pending-chart"]

    # The reviewer opens the reviewed chart, and that is remembered
    at.session_state["chart-diff-opened-or-closed"] = {2: True}
    at.run()
    assert _contents(at) == ["content of pending-chart", "content of reviewed-chart"]


def test_row_closes_once_reviewed():
    at = AppTest.from_function(_two_rows, default_timeout=30).run()
    # Even if the reviewer had closed and opened it before
    at.session_state["chart-diff-opened-or-closed"] = {1: True}
    at.run()

    at.button(key="approve-1").click().run()
    assert not at.exception
    assert _contents(at) == []
