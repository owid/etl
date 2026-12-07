import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
from owid.catalog import Table

STEP_PATH = Path(__file__).parents[1] / "etl/steps/data/garden/artificial_intelligence/2025-03-12/epoch_regressions.py"


def load_step_module():
    spec = importlib.util.spec_from_file_location("epoch_regressions", STEP_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def make_models(step, rates, noise=None):
    """Synthetic models growing exactly at the given rates, with enough models per period to pass the fit rule."""
    dates = pd.Series(
        list(pd.date_range("1950-07-02", "2009-11-22", periods=15))
        + list(pd.date_range("2010-05-13", step.END_DATE, periods=15))
    )
    fractional_years = step.to_fractional_year(dates).to_numpy()
    data = {
        "publication_date": dates,
        "days_since_1949": (dates - step.REFERENCE_DATE).dt.days,
    }
    rng = np.random.default_rng(0)
    for metric, (early_rate, recent_rate) in rates.items():
        values = np.where(
            dates < step.DL_ERA_START_DATE,
            early_rate ** (fractional_years - step.START_DATE.year),
            recent_rate ** (fractional_years - step.DL_ERA_START_DATE.year),
        )
        if noise and metric in noise:
            # Multiply by up to `noise` orders of magnitude in either direction, which drowns the trend.
            values = values * 10 ** rng.uniform(-noise[metric], noise[metric], len(values))
        data[metric] = values
    return Table(pd.DataFrame(data))


RATES = {
    "training_computation_petaflop": (1.5, 4.3),
    "parameters": (1.2, 2.2),
    "training_dataset_size__total": (1.3, 2.9),
}


def test_regression_values_and_dates_use_the_same_boundaries():
    step = load_step_module()
    trends = step.run_regression(make_models(step, RATES))

    for metric, (early_rate, recent_rate) in RATES.items():
        for start, end, rate, model in [
            (step.START_DATE, step.DL_ERA_START_DATE, early_rate, f"{early_rate:.1f}x/year between 1950–2010"),
            (step.DL_ERA_START_DATE, step.END_DATE, recent_rate, f"{recent_rate:.1f}x/year since 2010"),
        ]:
            actual = trends[trends["model"] == model].sort_values("days_since_1949")
            expected_days = (pd.Series([start, end]) - step.REFERENCE_DATE).dt.days.tolist()

            assert actual["days_since_1949"].tolist() == expected_days
            assert len(actual) == 2
            assert actual[metric].notna().all()


def test_loose_fits_get_no_trend_line():
    step = load_step_module()
    trends = step.run_regression(make_models(step, RATES, noise={"training_dataset_size__total": 12}))

    # The noisy metric loses both lines; the others keep theirs.
    assert "training_dataset_size__total" not in trends.columns or trends["training_dataset_size__total"].isna().all()
    assert trends["parameters"].notna().sum() == 4


def test_losing_a_required_trend_line_fails():
    step = load_step_module()
    models = make_models(step, RATES, noise={"training_computation_petaflop": 12})

    with np.testing.assert_raises_regex(AssertionError, "Expected a trend line in every period"):
        step.run_regression(models)


def test_fit_exponential_rejects_insufficient_observations():
    step = load_step_module()
    models = Table(pd.DataFrame({"frac_year": [2020.0], "metric": [1.0]}))

    with np.testing.assert_raises_regex(AssertionError, "At least two valid observations"):
        step.fit_exponential(models, "metric")


def test_fit_exponential_handles_nullable_values():
    step = load_step_module()
    models = Table(
        pd.DataFrame(
            {
                "frac_year": [2020.0, 2021.0, 2022.0],
                "metric": pd.Series([1.0, pd.NA, 4.0], dtype="Float64"),
            }
        )
    )

    _, slope, r_squared, n_models = step.fit_exponential(models, "metric")

    assert np.isclose(10**slope, 2.0)
    assert np.isclose(r_squared, 1.0)
    assert n_models == 2
