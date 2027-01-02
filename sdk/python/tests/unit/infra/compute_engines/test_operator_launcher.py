"""Real end-to-end coverage for the operator engines' in-pod driver.

The operator-backed engines (`flink_application`, `spark_application`) submit a
Kubernetes custom resource whose pod runs `operator.launcher.run_materialization`
against the configured stores. The engine-level unit tests mock Kubernetes and
only inspect manifests/status/cleanup, so they can pass even if the actual
materialization is broken. These tests exercise the real launcher path:
`run_materialization` → `materialize_single_feature_view` → online write +
`apply_materialization`, and assert online values, registry intervals, and
failure reporting.

These run on the `local` engine, since the launcher loop is the same for every engine.
The real Flink engine is covered in component/flink/test_flink_launcher.py.
"""

import tempfile

import pytest

from feast.infra.compute_engines.operator.launcher import run_materialization
from tests.utils.operator_launcher import (
    make_store,
    mat_config,
    run_and_assert_materialized,
)


def test_launcher_materializes_local_engine() -> None:
    """Launcher writes online values and commits a registry interval (local engine)."""
    run_and_assert_materialized(batch_engine=None)  # defaults to the local engine


def test_launcher_reports_failure_and_exits_nonzero() -> None:
    """A feature view that cannot be materialized is reported as a failure and the
    driver exits non-zero so the operator marks the job FAILED."""
    with tempfile.TemporaryDirectory() as data_dir:
        store, start, end = make_store(data_dir, batch_engine=None)
        feast_config = store.config.model_dump(by_alias=True, mode="json")

        with pytest.raises(SystemExit) as exc:
            run_materialization(feast_config, mat_config("does_not_exist", start, end))
        assert exc.value.code == 1
