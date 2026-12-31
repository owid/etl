"""The side panel that merges what changed in a chart in production into its version on staging.

What only production changed is taken over unless the reviewer says otherwise, and only what both sides changed needs a
decision. `config_merge.py` works out which is which, and `chart_diff_show.py` opens the panel.
"""

import ast
import html
import json
from textwrap import shorten
from typing import Any

import streamlit as st
import structlog
from sqlalchemy.orm import Session

from apps.chart_sync.admin_api import AdminAPI
from apps.wizard.app_pages.chart_diff.chart_changes import SettingChange
from apps.wizard.app_pages.chart_diff.chart_diff import ChartDiff
from apps.wizard.app_pages.chart_diff.config_merge import (
    DATA_PAGE,
    OUTSIDE_REVISIONS,
    PRODUCTION,
    PUBLISHED,
    STAGING,
    TAGS,
    UNKNOWN,
    Difference,
    Merge,
    Settings,
    apply_settings,
)
from apps.wizard.app_pages.chart_diff.utils import SOURCE
from apps.wizard.app_pages.chart_diff.what_changed import CSS, value_html
from etl.files import get_schema_from_url

log = structlog.get_logger()

ADMIN_REVISIONS_URL = "https://admin.owid.io/admin/charts/{chart_id}/edit?tab=revisions"
SIDES = {PRODUCTION: "Production", STAGING: "Staging"}

# Fields the admin API sets itself, so they are never sent back to it.
KEYS_NOT_SENT = (
    "bakedGrapherURL",
    "adminBaseUrl",
    "dataApiUrl",
)


class FieldParseError(Exception):
    """The text typed into a field's editor could not be read back into a config value."""

    def __init__(self, field_key: str, message: str):
        self.field_key = field_key
        super().__init__(message)


def as_text(value: Any) -> str:
    """Render a config value as text to edit.

    Strings are shown raw (a title stays a title, without quotes around it); everything else as JSON,
    which is what `parse_field_text` reads back.
    """
    if isinstance(value, str):
        return value
    return json.dumps(value, indent=2)


def parse_field_text(field_key: str, text: str, rendered_value: Any) -> Any:
    """Read the text of a field's editor back into a config value.

    `rendered_value` is the value the editor was seeded with, and its type decides how `text` is read.
    That matters: a string field must stay a string even when its content happens to look like
    something else (a note of "2024" is the string "2024", not the number 2024).

    Raises `FieldParseError` rather than silently falling back to the raw string, so that a malformed
    edit cannot write a string into a field that expects a list.
    """
    if isinstance(rendered_value, str):
        return text

    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass

    # Values shown as JSON come back as JSON, but a user may paste a Python repr (single quotes,
    # True/None), which json.loads rejects.
    try:
        value = ast.literal_eval(text)
    except Exception as e:
        # literal_eval raises a whole family of errors on input that is not a literal (ValueError,
        # SyntaxError, TypeError, MemoryError, RecursionError). They all mean the same thing here.
        raise FieldParseError(field_key, str(e)) from e

    try:
        # Not every Python literal is a value a chart config can hold: a set has no JSON form, and
        # neither does an out-of-range float.
        return json.loads(json.dumps(value, allow_nan=False))
    except (TypeError, ValueError) as e:
        raise FieldParseError(field_key, f"{type(value).__name__} is not a valid JSON value") from e


def resolve_field_value(field_key: str, text: str, rendered_text: str, rendered_value: Any) -> Any:
    """Value a conflicted field should take, given the content of its editor.

    An untouched editor keeps the chosen side's value exactly as it is, without a text round-trip, so
    types survive (a list stays a list). An emptied editor means "this field should not be set".
    """
    if text == rendered_text:
        return rendered_value
    if text.strip() == "":
        return None
    return parse_field_text(field_key, text, rendered_value)


def state_key(diff: ChartDiff) -> str:
    """Start of the keys of a conflict's widgets in the session state.

    It changes with every edit on either side, so that no choice is ever applied to values that the reviewer didn't see.
    """
    assert diff.target_chart is not None
    return f"conflict-{diff.chart_id}-{diff.source_chart.updatedAt}-{diff.target_chart.lastEditedAt}"


def toast_key(chart_id: int) -> str:
    """Key in the session state of what to say once a conflict is resolved, when the panel is gone."""
    return f"conflict-toast-{chart_id}"


class ConflictResolver:
    """Show what changed on both sides of a chart in conflict, and write the merged chart to staging."""

    def __init__(self, diff: ChartDiff, merge: Merge, session: Session):
        self.diff = diff
        self.merge = merge
        # Session on staging, to save that the conflict is resolved
        self.session = session

    def _key(self, difference: Difference, widget: str) -> str:
        return f"{state_key(self.diff)}-{'.'.join(map(str, difference.path))}-{widget}"

    def show(self) -> bool:
        """Show the content of the panel. Returns whether the conflict was just resolved."""
        st.html(CSS)
        self._show_edits()
        merge = self.merge
        if merge.to_decide:
            st.markdown("**Changed in production and on staging**")
            for difference in merge.to_decide:
                self._show_decision(difference)
        if merge.from_production:
            st.markdown("**Changed in production only** :gray[· uncheck what you don't want on staging]")
            for difference in merge.from_production:
                self._show_offer(difference)
        if merge.from_staging:
            labels = dict.fromkeys(difference.label.split(" › ")[0] for difference in merge.from_staging)
            st.markdown(f"**Changed on staging only** :gray[· stays as it is:] {', '.join(labels)}")
        return self._show_buttons()

    def _show_edits(self) -> None:
        """Say who edited the chart in production, and when."""
        edits = self.merge.edits
        if not edits:
            st.markdown(
                "Nobody edited this chart in the production admin since this staging server was created. Something else "
                "about it changed there, such as its topic tags or what it gets from ETL."
            )
            return
        last = edits[-1]
        text = f"**{last.author}** edited this chart in production on {last.created_at:%b %d, %H:%M}"
        if len(edits) > 1:
            text += f", the last of {len(edits)} edits since this staging server was created"
        st.markdown(f"{text}. [Revisions]({ADMIN_REVISIONS_URL.format(chart_id=self.diff.chart_id)})")

    def _show_decision(self, difference: Difference) -> None:
        """Let the reviewer choose a version of a setting, and edit it. Nothing is chosen for them."""
        with st.container(border=True):
            title = f"<h6>{html.escape(difference.label)}</h6>"
            st.html(f'<div class="what-changed">{title}{self._versions_html(difference)}</div>')
            sides = list(SIDES)
            if difference.missing_indicators:
                sides.remove(PRODUCTION)
                st.markdown(
                    f":small[This staging server doesn't have the indicators that production uses: "
                    f"{', '.join(difference.missing_indicators)}. To take them over, merge `master` into your branch, "
                    "wait until the server is updated, and refresh this chart.]"
                )
            choice = st.radio(
                f"Version of {difference.label}",
                options=sides,
                format_func=lambda side: f"Use {SIDES[side].lower()}",
                index=None,
                key=self._key(difference, "choice"),
                horizontal=True,
                label_visibility="collapsed",
            )
            if choice is not None and difference.path not in OUTSIDE_REVISIONS:
                self._show_editor(difference, choice)

    def _show_editor(self, difference: Difference, choice: int) -> None:
        """Edit the chosen version of a setting. Choosing the other one starts over."""
        text_key, choice_key = self._key(difference, "text"), self._key(difference, "text-of")
        value = _value(difference, choice)
        # A widget ignores `value` once its key has a state, so the text of the other version would stay
        if st.session_state.get(choice_key) != choice:
            st.session_state[text_key] = "" if value is None else as_text(value)
            st.session_state[choice_key] = choice
        st.text_area(
            "Edit it, if neither version is right",
            placeholder="Not set" if value is None else "Empty" if value == "" else "Without any text, it's removed",
            key=text_key,
            disabled=value is None,
        )

    def _show_offer(self, difference: Difference) -> None:
        """Let the reviewer leave out something that only production changed."""
        with st.container(border=True, gap="xsmall"):
            st.checkbox(f"**{difference.label}**", value=True, key=self._key(difference, "take"))
            st.html(f'<div class="what-changed">{self._versions_html(difference)}</div>')

    def _versions_html(self, difference: Difference) -> str:
        """The versions of a setting below each other, with what changed in each one highlighted."""

        def _html(old: Any, new: Any, side: str = "new") -> str:
            values = (self.merge.readable(difference.path, value) for value in (old, new))
            return value_html(SettingChange(difference.label, difference.label, *values), side)

        before, production, staging = difference.before, difference.production, difference.staging
        if before is UNKNOWN:
            rows = {"Production": _html(production, staging, "old"), "Staging": _html(production, staging)}
        else:
            rows = {"Before": _html(before, before), "Production": _html(before, production)}
            if difference not in self.merge.from_production:
                rows["Staging"] = _html(before, staging)
        if difference.author is not None and len({edit.author for edit in self.merge.edits}) > 1:
            rows["Production"] += f' <span class="muted">({html.escape(difference.author)})</span>'
        cells = "".join(f'<tr><td class="muted">{side}</td><td>{value}</td></tr>' for side, value in rows.items())
        return f'<table class="versions">{cells}</table>'

    def _show_buttons(self) -> bool:
        """Merge the chart, or leave it as it is. Returns whether that resolved the conflict."""
        if not self.merge.to_decide and not self.merge.from_production:
            st.markdown("There is nothing to merge.")
            return st.button("Mark as resolved", type="primary") and self._keep_staging()

        undecided = [d.label for d in self.merge.to_decide if st.session_state[self._key(d, "choice")] is None]
        with st.container(horizontal=True, vertical_alignment="center"):
            merge = st.button("Merge into staging", type="primary", disabled=bool(undecided))
            keep = st.button(
                "Keep staging as it is",
                type="tertiary",
                help="Resolve the conflict without changing anything. If you then approve the chart, what changed in "
                "production is lost.",
            )
            if undecided:
                st.caption(f"Choose a version first: {', '.join(undecided)}")
        return (keep and self._keep_staging()) or (merge and self._merge())

    def _values(self) -> Settings:
        """The new values of the settings that change on staging."""
        values: Settings = {
            difference.path: difference.production
            for difference in self.merge.from_production
            if st.session_state[self._key(difference, "take")]
        }
        for difference in self.merge.to_decide:
            choice = st.session_state[self._key(difference, "choice")]
            value = _value(difference, choice)
            text = st.session_state.get(self._key(difference, "text"))
            if text is not None and value is not None:
                value = resolve_field_value(difference.label, text, as_text(value), value)
            if value != difference.staging:
                values[difference.path] = value
        return values

    def _merge(self) -> bool:
        """Write the merged chart to staging. If that fails, say why."""
        try:
            values = self._values()
        except FieldParseError as e:
            st.error(f"Nothing was written, because the text for **{e.field_key}** isn't valid JSON ({e}).")
            return False
        if not values:
            return self._keep_staging()

        with st.spinner("Merging…"):
            try:
                self._write(values)
            except Exception as e:
                log.warning("chart_diff.merge_failed", chart_id=self.diff.chart_id, error=str(e))
                editor = SOURCE.chart_admin_site(self.diff.chart_id)
                # The error can come with the whole config
                st.error(
                    f"The chart couldn't be updated on staging: {shorten(str(e), 300, placeholder='…')}\n\nYou can also "
                    f"change it in [its editor]({editor}), and then choose _Keep staging as it is_."
                )
                return False
        log.info(
            "chart_diff.merged", chart_id=self.diff.chart_id, settings=[".".join(map(str, path)) for path in values]
        )
        n = len(values)
        self._resolve(f"merged {n} change{'s' if n > 1 else ''} into staging")
        return True

    def _write(self, values: Settings) -> None:
        """Change some settings of the chart on staging, and nothing else."""
        api, chart_id = AdminAPI(SOURCE), self.diff.chart_id
        user_id = self.diff.source_chart.lastEditedByUserId
        of_config = {path: value for path, value in values.items() if path not in (PUBLISHED, TAGS, DATA_PAGE)}
        if of_config:
            config = apply_settings(self.diff.source_chart.config, of_config)
            config = {key: value for key, value in config.items() if key not in KEYS_NOT_SENT}
            # Only to check it. What this returns has all the defaults filled in, and the chart would stop following its
            # indicator's settings.
            # Imported here: the schema library takes about a second to load, and only this needs it.
            from etl.indicator_upgrade.schema import validate_chart_config_and_set_defaults

            validate_chart_config_and_set_defaults(config, schema=get_schema_from_url(config["$schema"]))
            api.update_chart(chart_id=chart_id, chart_config=config, user_id=user_id)
        if PUBLISHED in values or DATA_PAGE in values:
            api.patch_chart(
                chart_id, published=values.get(PUBLISHED), force_datapage=values.get(DATA_PAGE), user_id=user_id
            )
        if TAGS in values:
            api.set_tags(chart_id, values[TAGS], user_id=user_id)

    def _keep_staging(self) -> bool:
        self._resolve("conflict resolved, staging stays as it is")
        return True

    def _resolve(self, message: str) -> None:
        self.diff.set_conflict_to_resolved(self.session)
        st.session_state[toast_key(self.diff.chart_id)] = f"**{self.diff.slug}**: {message}"


def _value(difference: Difference, side: int) -> Any:
    return difference.production if side == PRODUCTION else difference.staging
