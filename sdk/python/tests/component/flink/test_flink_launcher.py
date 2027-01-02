"""The operator launcher materializes through the real Flink engine.

The `flink_application` engine runs this launcher inside its pod. The same test on
the local engine is in unit/infra/compute_engines/test_operator_launcher.py.
"""

import pytest

from tests.utils.operator_launcher import run_and_assert_materialized


@pytest.mark.xfail(
    raises=SystemExit,
    strict=True,
    reason="FlinkComputeEngine cannot read from the default Dask offline store: it "
    "expects the pandas index as a column, and PyFlink cannot collect timestamps "
    "that have a time zone.",
)
def test_launcher_materializes_flink_engine() -> None:
    run_and_assert_materialized(batch_engine={"type": "flink.engine"})
