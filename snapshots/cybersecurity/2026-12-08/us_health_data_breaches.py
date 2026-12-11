"""Script to create a snapshot of dataset.

The HHS breach portal is a JavaServer Faces app with no direct download link: the CSV export is a form post that
only works within a browsing session. This script opens the report page, exports the "Under Investigation" list,
switches to the "Archive" tab, exports it too, and stacks both lists with a column ("List") saying which one each row
came from.
"""

import io
import re

import pandas as pd
import requests

from etl.helpers import PathFinder

paths = PathFinder(__file__)

URL_FRONT_PAGE = "https://ocrportal.hhs.gov/ocr/breach/breach_frontpage.jsf"
URL_REPORT = "https://ocrportal.hhs.gov/ocr/breach/breach_report_hip.jsf"

# Column labels of the breach report, as the portal shows them on the page.
COLUMNS = [
    "Name of Covered Entity",
    "State",
    "Covered Entity Type",
    "Individuals Affected",
    "Breach Submission Date",
    "Type of Breach",
    "Location of Breached Information",
    "Business Associate Present",
    "Web Description",
]


def _view_state(html: str) -> str:
    """Extract the JSF view state, which every form post must send back."""
    match = re.search(r'name="javax\.faces\.ViewState"[^>]*value="([^"]+)"', html)
    assert match, "Could not find the JSF view state on the page."
    return match.group(1)


def _link_id(html: str, pattern: str) -> str:
    """Find the id of the JSF command link whose content matches the given pattern."""
    match = re.search(r"jsfcljs\(document\.getElementById\('ocrForm'\),\{'([^']+)'[^>]*>\s*" + pattern, html)
    assert match, f"Could not find a link matching {pattern!r}."
    return match.group(1)


def _post_form(session: requests.Session, url: str, html: str, control: str) -> requests.Response:
    """Submit the page's form as if the given command link had been clicked."""
    fields = {"ocrForm": "ocrForm", control: control, "javax.faces.ViewState": _view_state(html)}
    response = session.post(url, files={key: (None, value) for key, value in fields.items()}, timeout=300)
    response.raise_for_status()
    return response


def _export_csv(session: requests.Session, html: str) -> pd.DataFrame:
    """Click the 'Export as CSV' button of the current report page, and parse the result."""
    response = _post_form(session, URL_REPORT, html, _link_id(html, r'<img[^>]*title="Export as CSV"'))
    df = pd.read_csv(io.StringIO(response.text), dtype=str)
    # The CSV export labels two columns with internal component names that change every session (e.g.
    # "javax.faces.component.UIPanel@4282b6e1"). Give those the labels the portal shows; keep the others as exported.
    assert len(df.columns) == len(COLUMNS), f"Unexpected columns in the export: {list(df.columns)}."
    for exported, label in zip(df.columns, COLUMNS):
        assert exported == label or exported.startswith("javax.faces.component."), f"Unexpected column {exported!r}."
    df.columns = COLUMNS
    return df


def run(upload: bool = True) -> None:
    """Create a new snapshot.

    Args:
        upload: Whether to upload the snapshot to S3.
    """
    # Init Snapshot object
    snap = paths.init_snapshot()

    # Open the front page, then follow its link to the HIPAA breach reports.
    session = requests.Session()
    session.headers["User-Agent"] = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"
    front = session.get(URL_FRONT_PAGE, timeout=120).text
    report = _post_form(session, URL_FRONT_PAGE, front, _link_id(front, "View HIPAA Breach Reports")).text

    # Export the breaches still under investigation (the tab shown by default).
    df_open = _export_csv(session, report)

    # Switch to the archive tab (an AJAX tab change), then export it.
    match = re.search(r'id="(ocrForm:[^":]+):archiveTab"', report)
    assert match, "Could not find the archive tab."
    tab_view = match.group(1)
    response = session.post(
        URL_REPORT,
        data={
            "javax.faces.partial.ajax": "true",
            "javax.faces.source": tab_view,
            "javax.faces.partial.execute": tab_view,
            "javax.faces.partial.render": "ocrForm:breachReports ocrForm:results",
            "javax.faces.behavior.event": "tabChange",
            "javax.faces.partial.event": "tabChange",
            f"{tab_view}_contentLoad": "true",
            f"{tab_view}_newTab": f"{tab_view}:archiveTab",
            f"{tab_view}_tabindex": "1",
            "ocrForm": "ocrForm",
            "javax.faces.ViewState": _view_state(report),
        },
        headers={"Faces-Request": "partial/ajax", "X-Requested-With": "XMLHttpRequest"},
        timeout=300,
    )
    response.raise_for_status()
    df_archive = _export_csv(session, report)

    # Sanity check: in December 2026 the lists held about 700 and 7,400 reports, and the archive only grows.
    assert len(df_open) > 100, f"Unexpectedly few reports under investigation: {len(df_open)}."
    assert len(df_archive) > 7_000, f"Unexpectedly few archived reports: {len(df_archive)}."

    # Stack both lists, recording which one each report came from.
    df = pd.concat([df_open.assign(List="Under investigation"), df_archive.assign(List="Archive")], ignore_index=True)

    # Save snapshot.
    snap.create_snapshot(data=df, upload=upload)
