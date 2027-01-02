"""Monitoring metrics computed by the Snowflake offline store match a known dataset.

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


class TestSnowflakeComputeCorrectness:
    """Tests Snowflake result parsing with mocked cursor.

    The cursor returns exactly the row format Snowflake would produce.
    This validates column indexing, opt_float, null_count math, and
    histogram assembly without needing a live Snowflake account.
    """

    def _make_mock_cursor(self, fetchone_val=None, fetchall_val=None):
        from unittest.mock import MagicMock

        cursor = MagicMock()
        cursor.fetchone.return_value = fetchone_val
        cursor.fetchall.return_value = fetchall_val or []
        return cursor

    def test_numeric_stats(self):
        from unittest.mock import MagicMock, patch

        from feast.infra.offline_stores.snowflake import (
            _snowflake_sql_numeric_stats,
        )

        vals = NUMERIC_VALUES
        mean_v = statistics.mean(vals)
        stddev_v = statistics.stdev(vals)
        # row: COUNT(*), then per-feature: nn, avg, stddev, min, max, p50..p99
        stats_row = (
            10,
            10,
            mean_v,
            stddev_v,
            1.0,
            10.0,
            5.5,
            7.75,
            9.1,
            9.55,
            9.91,
        )
        stats_cursor = self._make_mock_cursor(fetchone_val=stats_row)
        hist_row_data = [(1, 2), (2, 2), (3, 2), (4, 2), (5, 2)]
        hist_cursor = self._make_mock_cursor(fetchall_val=hist_row_data)

        call_count = [0]

        def mock_execute(conn, query):
            call_count[0] += 1
            return stats_cursor if call_count[0] == 1 else hist_cursor

        with patch(
            "feast.infra.offline_stores.snowflake.execute_snowflake_statement",
            side_effect=mock_execute,
        ):
            results = _snowflake_sql_numeric_stats(
                MagicMock(),
                "test_table",
                ["numeric_col"],
                "1=1",
                histogram_bins=5,
            )

        assert len(results) == 1
        r = results[0]
        expected = expected_numeric_stats()
        assert_numeric_correctness(r, expected, "snowflake_numeric")
        assert r["histogram"] is not None
        assert sum(r["histogram"]["counts"]) == 10

    def test_numeric_stats_with_nulls(self):
        from unittest.mock import MagicMock, patch

        from feast.infra.offline_stores.snowflake import (
            _snowflake_sql_numeric_stats,
        )

        vals = NON_NULL_VALUES
        stats_row = (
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
        stats_cursor = self._make_mock_cursor(fetchone_val=stats_row)
        hist_cursor = self._make_mock_cursor(
            fetchall_val=[(1, 1), (2, 1), (3, 1), (4, 1), (5, 1)]
        )

        call_count = [0]

        def mock_execute(conn, query):
            call_count[0] += 1
            return stats_cursor if call_count[0] == 1 else hist_cursor

        with patch(
            "feast.infra.offline_stores.snowflake.execute_snowflake_statement",
            side_effect=mock_execute,
        ):
            results = _snowflake_sql_numeric_stats(
                MagicMock(),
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
        from unittest.mock import MagicMock, patch

        from feast.infra.offline_stores.snowflake import (
            _snowflake_sql_categorical_stats,
        )

        rows = [
            (10, 0, 4, "a", 4),
            (10, 0, 4, "b", 3),
            (10, 0, 4, "c", 2),
            (10, 0, 4, "d", 1),
        ]
        cursor = self._make_mock_cursor(fetchall_val=rows)

        with patch(
            "feast.infra.offline_stores.snowflake.execute_snowflake_statement",
            return_value=cursor,
        ):
            result = _snowflake_sql_categorical_stats(
                MagicMock(),
                "t",
                "cat_col",
                "1=1",
                top_n=10,
            )

        expected = expected_categorical_stats()
        assert_categorical_correctness(result, expected, "snowflake_categorical")

    def test_empty_result(self):
        from unittest.mock import MagicMock, patch

        from feast.infra.offline_stores.snowflake import (
            _snowflake_sql_numeric_stats,
        )

        cursor = self._make_mock_cursor(fetchone_val=None)
        with patch(
            "feast.infra.offline_stores.snowflake.execute_snowflake_statement",
            return_value=cursor,
        ):
            results = _snowflake_sql_numeric_stats(
                MagicMock(),
                "t",
                ["col"],
                "1=1",
                histogram_bins=5,
            )

        assert len(results) == 1
        assert results[0]["mean"] is None
        assert results[0]["row_count"] == 0
