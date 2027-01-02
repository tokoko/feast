"""Monitoring metrics computed by the Redshift offline store match a known dataset.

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


class TestRedshiftComputeCorrectness:
    """Tests Redshift result parsing with mocked _redshift_execute_fetch_rows.

    Redshift Data API returns rows as lists of field dicts, e.g.
    [{"longValue": 10}, {"doubleValue": 5.5}, ...].
    """

    def _long(self, v):
        return {"longValue": v}

    def _double(self, v):
        return {"doubleValue": v}

    def _string(self, v):
        return {"stringValue": v}

    def _null(self):
        return {"isNull": True}

    def test_numeric_stats(self):
        from unittest.mock import patch

        from feast.infra.offline_stores.redshift import (
            _redshift_sql_numeric_stats,
        )

        vals = NUMERIC_VALUES
        row = [
            self._long(10),  # COUNT(*)
            self._long(10),  # COUNT(col)
            self._double(statistics.mean(vals)),  # AVG
            self._double(statistics.stdev(vals)),  # STDDEV_SAMP
            self._double(1.0),  # MIN
            self._double(10.0),  # MAX
            self._double(5.5),  # p50
            self._double(7.75),  # p75
            self._double(9.1),  # p90
            self._double(9.55),  # p95
            self._double(9.91),  # p99
        ]
        hist_rows = [[self._long(i + 1), self._long(2)] for i in range(5)]

        call_count = [0]

        def mock_fetch(config, sql):
            call_count[0] += 1
            return [row] if call_count[0] == 1 else hist_rows

        with patch(
            "feast.infra.offline_stores.redshift._redshift_execute_fetch_rows",
            side_effect=mock_fetch,
        ):
            from unittest.mock import MagicMock

            results = _redshift_sql_numeric_stats(
                MagicMock(),
                "test_table",
                ["numeric_col"],
                "1=1",
                histogram_bins=5,
            )

        assert len(results) == 1
        r = results[0]
        expected = expected_numeric_stats()
        assert_numeric_correctness(r, expected, "redshift_numeric")
        assert r["histogram"] is not None
        assert sum(r["histogram"]["counts"]) == 10

    def test_numeric_stats_with_nulls(self):
        from unittest.mock import MagicMock, patch

        from feast.infra.offline_stores.redshift import (
            _redshift_sql_numeric_stats,
        )

        vals = NON_NULL_VALUES
        row = [
            self._long(10),
            self._long(5),
            self._double(statistics.mean(vals)),
            self._double(statistics.stdev(vals)),
            self._double(1.0),
            self._double(9.0),
            self._double(5.0),
            self._double(7.0),
            self._double(8.6),
            self._double(8.8),
            self._double(8.96),
        ]
        hist_rows = [[self._long(i + 1), self._long(1)] for i in range(5)]

        call_count = [0]

        def mock_fetch(config, sql):
            call_count[0] += 1
            return [row] if call_count[0] == 1 else hist_rows

        with patch(
            "feast.infra.offline_stores.redshift._redshift_execute_fetch_rows",
            side_effect=mock_fetch,
        ):
            results = _redshift_sql_numeric_stats(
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

        from feast.infra.offline_stores.redshift import (
            _redshift_sql_categorical_stats,
        )

        rows = [
            [
                self._long(10),
                self._long(0),
                self._long(4),
                self._string("a"),
                self._long(4),
            ],
            [
                self._long(10),
                self._long(0),
                self._long(4),
                self._string("b"),
                self._long(3),
            ],
            [
                self._long(10),
                self._long(0),
                self._long(4),
                self._string("c"),
                self._long(2),
            ],
            [
                self._long(10),
                self._long(0),
                self._long(4),
                self._string("d"),
                self._long(1),
            ],
        ]

        with patch(
            "feast.infra.offline_stores.redshift._redshift_execute_fetch_rows",
            return_value=rows,
        ):
            result = _redshift_sql_categorical_stats(
                MagicMock(),
                "t",
                "cat_col",
                "1=1",
                top_n=10,
            )

        expected = expected_categorical_stats()
        assert_categorical_correctness(result, expected, "redshift_categorical")

    def test_empty_result(self):
        from unittest.mock import MagicMock, patch

        from feast.infra.offline_stores.redshift import (
            _redshift_sql_numeric_stats,
        )

        with patch(
            "feast.infra.offline_stores.redshift._redshift_execute_fetch_rows",
            return_value=[],
        ):
            results = _redshift_sql_numeric_stats(
                MagicMock(),
                "t",
                ["col"],
                "1=1",
                histogram_bins=5,
            )

        assert len(results) == 1
        assert results[0]["mean"] is None
        assert results[0]["row_count"] == 0
