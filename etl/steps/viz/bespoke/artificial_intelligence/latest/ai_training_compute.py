"""Bespoke viz step writing the JSON file read by owid-grapher's ai-training-compute scatter.

One file, `ai-training-compute.metadata.json`, so the chart loads with a single request:

* provenance derived from the garden metadata of training compute (see `etl.viz.bespoke`), for the
  chart's source line and methods-and-sources box;
* `models`: one entry per notable AI model with a training compute figure, as parallel arrays
  (model name, publication date, training compute in FLOP, whether it was reported or estimated,
  developer group, and Epoch AI's confidence in the figure).
"""

import pandas as pd
from owid.datautils.io.json import save_json

from etl.helpers import PathFinder
from etl.viz.bespoke import add_feed_metadata, build_feed_metadata

paths = PathFinder(__file__)

FILE_SLUG = "ai-training-compute"
JSON_KWARGS = {"separators": (",", ":"), "ensure_ascii": False}

# The bundle's field name for each garden column of a model's color or uncertainty.
CATEGORICAL_COLUMNS = {
    "training_compute_reporting": "reporting",
    "developer_group": "developer",
    "training_compute_confidence": "confidence",
}


def run() -> None:
    #
    # Load inputs.
    #
    ds = paths.load_dataset("epoch")
    tb = ds.read("epoch")

    metadata = build_feed_metadata(
        title="Computation used to train notable AI models",
        columns={"Training computation": tb["training_compute_flop"]},
        update_period_days=ds.metadata.update_period_days,
        non_redistributable=ds.metadata.non_redistributable,
    )

    #
    # Process data.
    #
    # Only models with a training compute figure can be placed on the chart.
    tb = tb[tb["training_compute_flop"] > 0]
    tb = tb.sort_values(["publication_date", "model"], kind="stable").reset_index(drop=True)
    assert not tb["model"].duplicated().any(), "Model names should be unique: the chart labels models by name."
    assert tb["training_compute_reporting"].notna().all(), "Every model with compute should be reported or estimated."

    def to_list(column: str) -> list:
        return [None if pd.isna(v) else str(v) for v in tb[column]]

    models = {
        "model": tb["model"].astype(str).tolist(),
        "date": tb["publication_date"].dt.strftime("%Y-%m-%d").tolist(),
        # Full precision: the tooltip shows the figure, and float() keeps it exact in JSON.
        "trainingComputeFlop": [float(v) for v in tb["training_compute_flop"]],
        **{field: to_list(column) for column, field in CATEGORICAL_COLUMNS.items()},
    }

    #
    # Save outputs.
    #
    save_json(
        add_feed_metadata({"models": models}, metadata),
        paths.output_dir / f"{FILE_SLUG}.metadata.json",
        **JSON_KWARGS,
    )
