"""Monitoring metrics computed by the Dask offline store match a known dataset.

The same checks for other offline stores are in component/<backend>.
"""

import pyarrow as pa
import pytest

from tests.utils.monitoring_golden import (
    CATEGORICAL_VALUES,
    NUMERIC_VALUES,
    NUMERIC_WITH_NULLS,
    assert_categorical_correctness,
    assert_histogram_correctness,
    assert_numeric_correctness,
    expected_categorical_stats,
    expected_numeric_stats,
    expected_numeric_with_nulls_stats,
)


class TestDaskComputeCorrectness:
    """Test Dask/PyArrow compute helpers produce correct metric values."""

    def test_numeric_stats_basic(self):
        from feast.infra.offline_stores.dask import _dask_compute_numeric_metrics

        col = pa.chunked_array([pa.array(NUMERIC_VALUES, type=pa.float64())])
        result = _dask_compute_numeric_metrics(col, histogram_bins=5)

        expected = expected_numeric_stats()
        result["feature_name"] = "test"
        assert_numeric_correctness(result, expected, "dask_numeric")
        assert_histogram_correctness(result, "dask_numeric", expected_bins=5)

    def test_numeric_stats_with_nulls(self):
        from feast.infra.offline_stores.dask import _dask_compute_numeric_metrics

        col = pa.chunked_array([pa.array(NUMERIC_WITH_NULLS, type=pa.float64())])
        result = _dask_compute_numeric_metrics(col, histogram_bins=5)
        result["feature_name"] = "test"

        expected = expected_numeric_with_nulls_stats()
        assert_numeric_correctness(result, expected, "dask_numeric_nulls")
        assert_histogram_correctness(result, "dask_numeric_nulls", expected_bins=5)

    def test_numeric_all_nulls(self):
        from feast.infra.offline_stores.dask import _dask_compute_numeric_metrics

        col = pa.chunked_array([pa.array([None, None, None], type=pa.float64())])
        result = _dask_compute_numeric_metrics(col, histogram_bins=5)

        assert result["row_count"] == 3
        assert result["null_count"] == 3
        assert result["mean"] is None
        assert result["histogram"] is None

    def test_numeric_empty(self):
        from feast.infra.offline_stores.dask import _dask_compute_numeric_metrics

        col = pa.chunked_array([pa.array([], type=pa.float64())])
        result = _dask_compute_numeric_metrics(col, histogram_bins=5)

        assert result["row_count"] == 0
        assert result["mean"] is None

    def test_numeric_single_value(self):
        from feast.infra.offline_stores.dask import _dask_compute_numeric_metrics

        col = pa.chunked_array([pa.array([42.0], type=pa.float64())])
        result = _dask_compute_numeric_metrics(col, histogram_bins=5)

        assert result["mean"] == pytest.approx(42.0)
        assert result["min_val"] == 42.0
        assert result["max_val"] == 42.0
        assert result["stddev"] is None  # STDDEV_SAMP of single value

    def test_numeric_large_dataset_percentiles(self):
        from feast.infra.offline_stores.dask import _dask_compute_numeric_metrics

        vals = list(range(1, 1001))
        col = pa.chunked_array([pa.array(vals, type=pa.float64())])
        result = _dask_compute_numeric_metrics(col, histogram_bins=10)

        assert result["mean"] == pytest.approx(500.5, abs=0.1)
        assert result["p50"] == pytest.approx(500.5, abs=5.0)
        assert result["p90"] == pytest.approx(900.0, abs=10.0)
        assert result["p99"] == pytest.approx(990.0, abs=10.0)
        result["feature_name"] = "test"
        assert_histogram_correctness(result, "dask_large", expected_bins=10)

    def test_categorical_stats_basic(self):
        from feast.infra.offline_stores.dask import _dask_compute_categorical_metrics

        col = pa.chunked_array([pa.array(CATEGORICAL_VALUES, type=pa.string())])
        result = _dask_compute_categorical_metrics(col, top_n=10)
        result["feature_name"] = "test"

        expected = expected_categorical_stats()
        assert_categorical_correctness(result, expected, "dask_categorical")

    def test_categorical_with_nulls(self):
        from feast.infra.offline_stores.dask import _dask_compute_categorical_metrics

        vals = ["a", None, "b", None, "a", "c"]
        col = pa.chunked_array([pa.array(vals, type=pa.string())])
        result = _dask_compute_categorical_metrics(col, top_n=10)

        assert result["row_count"] == 6
        assert result["null_count"] == 2
        assert result["null_rate"] == pytest.approx(1 / 3, abs=1e-4)
        assert result["histogram"]["unique_count"] == 3

    def test_categorical_top_n_truncation(self):
        from feast.infra.offline_stores.dask import _dask_compute_categorical_metrics

        col = pa.chunked_array([pa.array(CATEGORICAL_VALUES, type=pa.string())])
        result = _dask_compute_categorical_metrics(col, top_n=2)

        assert len(result["histogram"]["values"]) == 2
        assert result["histogram"]["other_count"] > 0
        total = (
            sum(e["count"] for e in result["histogram"]["values"])
            + result["histogram"]["other_count"]
        )
        assert total == 10

    def test_categorical_all_nulls(self):
        from feast.infra.offline_stores.dask import _dask_compute_categorical_metrics

        col = pa.chunked_array([pa.array([None, None], type=pa.string())])
        result = _dask_compute_categorical_metrics(col, top_n=10)

        assert result["null_count"] == 2
        assert result["histogram"] is None
