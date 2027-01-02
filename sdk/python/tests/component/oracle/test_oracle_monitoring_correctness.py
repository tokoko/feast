"""Monitoring metrics computed by the Oracle offline store match a known dataset.

The connection is mocked; the SQL results are parsed for real.
"""

import statistics

import pytest

from tests.utils.monitoring_golden import (
    NON_NULL_VALUES,
    NUMERIC_VALUES,
    assert_categorical_correctness,
    assert_numeric_correctness,
    expected_categorical_stats,
    expected_numeric_stats,
)


class TestOracleComputeCorrectness:
    """Tests Oracle result parsing with mocked Ibis connection.

    _oracle_fetchall returns list of tuples (positional indexing).
    """

    def test_numeric_stats(self):
        from unittest.mock import patch

        from feast.infra.offline_stores.contrib.oracle_offline_store.oracle import (
            _oracle_numeric_stats,
        )

        vals = NUMERIC_VALUES
        row = (
            10,
            10,
            statistics.mean(vals),
            statistics.stdev(vals),
            1.0,
            10.0,
            5.5,
            7.75,
            9.1,
            9.55,
            9.91,
        )
        hist_rows = [(i + 1, 2) for i in range(5)]

        call_count = [0]

        def mock_fetchall(con, sql):
            call_count[0] += 1
            return [row] if call_count[0] == 1 else hist_rows

        with patch(
            "feast.infra.offline_stores.contrib.oracle_offline_store.oracle._oracle_fetchall",
            side_effect=mock_fetchall,
        ):
            results = _oracle_numeric_stats(
                None,
                "test_table",
                ["numeric_col"],
                "1=1",
                histogram_bins=5,
            )

        assert len(results) == 1
        r = results[0]
        expected = expected_numeric_stats()
        assert_numeric_correctness(r, expected, "oracle_numeric")
        assert r["histogram"] is not None
        assert sum(r["histogram"]["counts"]) == 10

    def test_numeric_stats_with_nulls(self):
        from unittest.mock import patch

        from feast.infra.offline_stores.contrib.oracle_offline_store.oracle import (
            _oracle_numeric_stats,
        )

        vals = NON_NULL_VALUES
        row = (
            10,
            5,
            statistics.mean(vals),
            statistics.stdev(vals),
            1.0,
            9.0,
            5.0,
            7.0,
            8.6,
            8.8,
            8.96,
        )
        hist_rows = [(i + 1, 1) for i in range(5)]

        call_count = [0]

        def mock_fetchall(con, sql):
            call_count[0] += 1
            return [row] if call_count[0] == 1 else hist_rows

        with patch(
            "feast.infra.offline_stores.contrib.oracle_offline_store.oracle._oracle_fetchall",
            side_effect=mock_fetchall,
        ):
            results = _oracle_numeric_stats(
                None,
                "t",
                ["col"],
                "1=1",
                histogram_bins=5,
            )

        r = results[0]
        assert r["null_count"] == 5
        assert r["null_rate"] == pytest.approx(0.5)
        assert r["mean"] == pytest.approx(5.0, abs=1e-4)

    def test_categorical_stats(self):
        from unittest.mock import patch

        from feast.infra.offline_stores.contrib.oracle_offline_store.oracle import (
            _oracle_categorical_stats,
        )

        rows = [
            (10, 0, 4, "a", 4),
            (10, 0, 4, "b", 3),
            (10, 0, 4, "c", 2),
            (10, 0, 4, "d", 1),
        ]

        with patch(
            "feast.infra.offline_stores.contrib.oracle_offline_store.oracle._oracle_fetchall",
            return_value=rows,
        ):
            result = _oracle_categorical_stats(
                None,
                "t",
                "cat_col",
                "1=1",
                top_n=10,
            )

        expected = expected_categorical_stats()
        assert_categorical_correctness(result, expected, "oracle_categorical")

    def test_empty_result(self):
        from unittest.mock import patch

        from feast.infra.offline_stores.contrib.oracle_offline_store.oracle import (
            _oracle_numeric_stats,
        )

        with patch(
            "feast.infra.offline_stores.contrib.oracle_offline_store.oracle._oracle_fetchall",
            return_value=[None],
        ):
            results = _oracle_numeric_stats(
                None,
                "t",
                ["col"],
                "1=1",
                histogram_bins=5,
            )

        assert len(results) == 1
        assert results[0]["mean"] is None
        assert results[0]["row_count"] == 0

    def test_multiple_features(self):
        from unittest.mock import patch

        from feast.infra.offline_stores.contrib.oracle_offline_store.oracle import (
            _oracle_numeric_stats,
        )

        row = (
            10,
            # Feature 0: numeric_col
            10,
            5.5,
            3.03,
            1.0,
            10.0,
            5.5,
            7.75,
            9.1,
            9.55,
            9.91,
            # Feature 1: numeric_with_nulls
            5,
            5.0,
            3.16,
            1.0,
            9.0,
            5.0,
            7.0,
            8.6,
            8.8,
            8.96,
        )
        hist_rows = [(i + 1, 2) for i in range(5)]

        call_count = [0]

        def mock_fetchall(con, sql):
            call_count[0] += 1
            return [row] if call_count[0] == 1 else hist_rows

        with patch(
            "feast.infra.offline_stores.contrib.oracle_offline_store.oracle._oracle_fetchall",
            side_effect=mock_fetchall,
        ):
            results = _oracle_numeric_stats(
                None,
                "t",
                ["col_a", "col_b"],
                "1=1",
                histogram_bins=5,
            )

        assert len(results) == 2
        assert results[0]["mean"] == pytest.approx(5.5, abs=1e-2)
        assert results[1]["mean"] == pytest.approx(5.0, abs=1e-2)
        assert results[0]["null_count"] == 0
        assert results[1]["null_count"] == 5
