"""Monitoring metrics computed by the BigQuery offline store match a known dataset.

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


class TestBigQueryComputeCorrectness:
    """Tests BigQuery result parsing with mocked client.

    BigQuery results use dict-like row access (row["column_name"]).
    """

    def _make_mock_bq_row(self, data: dict):
        """Create an object supporting both dict-key and index access."""

        class BQRow:
            def __init__(self, d):
                self._data = d
                self._keys = list(d.keys())

            def __getitem__(self, key):
                if isinstance(key, int):
                    return self._data[self._keys[key]]
                return self._data[key]

        return BQRow(data)

    def _make_mock_job(self, rows):
        from unittest.mock import MagicMock

        job = MagicMock()
        job.result.return_value = None
        job.__iter__ = lambda self_: iter(rows)
        return job

    def test_numeric_stats(self):
        from unittest.mock import MagicMock, patch

        from feast.infra.offline_stores.bigquery import _bq_numeric_stats

        vals = NUMERIC_VALUES
        row_data = {
            "_row_count": 10,
            "c0_nn": 10,
            "c0_avg": statistics.mean(vals),
            "c0_stddev": statistics.stdev(vals),
            "c0_min": 1.0,
            "c0_max": 10.0,
            "c0_p50": 5.5,
            "c0_p75": 7.75,
            "c0_p90": 9.1,
            "c0_p95": 9.55,
            "c0_p99": 9.91,
        }
        stats_row = self._make_mock_bq_row(row_data)
        stats_job = self._make_mock_job([stats_row])

        hist_rows = [
            self._make_mock_bq_row({"bucket": i + 1, "cnt": 2}) for i in range(5)
        ]
        hist_job = self._make_mock_job(hist_rows)

        call_count = [0]

        def mock_query(sql, *args, **kwargs):
            call_count[0] += 1
            return stats_job if call_count[0] == 1 else hist_job

        mock_config = MagicMock()
        mock_config.offline_store.billing_project_id = "proj"
        mock_config.offline_store.project_id = "proj"
        mock_config.offline_store.location = "US"

        with patch(
            "feast.infra.offline_stores.bigquery._get_bigquery_client"
        ) as mock_client:
            mock_client.return_value.query = mock_query
            results = _bq_numeric_stats(
                mock_config,
                "test_table",
                ["numeric_col"],
                "1=1",
                histogram_bins=5,
            )

        assert len(results) == 1
        r = results[0]
        expected = expected_numeric_stats()
        assert_numeric_correctness(r, expected, "bq_numeric")
        assert r["histogram"] is not None
        assert sum(r["histogram"]["counts"]) == 10

    def test_numeric_stats_with_nulls(self):
        from unittest.mock import MagicMock, patch

        from feast.infra.offline_stores.bigquery import _bq_numeric_stats

        vals = NON_NULL_VALUES
        row_data = {
            "_row_count": 10,
            "c0_nn": 5,
            "c0_avg": statistics.mean(vals),
            "c0_stddev": statistics.stdev(vals),
            "c0_min": 1.0,
            "c0_max": 9.0,
            "c0_p50": 5.0,
            "c0_p75": 7.0,
            "c0_p90": 8.6,
            "c0_p95": 8.8,
            "c0_p99": 8.96,
        }
        stats_row = self._make_mock_bq_row(row_data)
        stats_job = self._make_mock_job([stats_row])
        hist_job = self._make_mock_job(
            [self._make_mock_bq_row({"bucket": i + 1, "cnt": 1}) for i in range(5)]
        )

        call_count = [0]

        def mock_query(sql, *args, **kwargs):
            call_count[0] += 1
            return stats_job if call_count[0] == 1 else hist_job

        mock_config = MagicMock()
        mock_config.offline_store.billing_project_id = "proj"
        mock_config.offline_store.project_id = "proj"
        mock_config.offline_store.location = "US"

        with patch(
            "feast.infra.offline_stores.bigquery._get_bigquery_client"
        ) as mock_client:
            mock_client.return_value.query = mock_query
            results = _bq_numeric_stats(
                mock_config,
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

        from feast.infra.offline_stores.bigquery import _bq_categorical_stats

        rows = [
            self._make_mock_bq_row(
                {
                    "row_count": 10,
                    "null_count": 0,
                    "unique_count": 4,
                    "value": "a",
                    "cnt": 4,
                }
            ),
            self._make_mock_bq_row(
                {
                    "row_count": 10,
                    "null_count": 0,
                    "unique_count": 4,
                    "value": "b",
                    "cnt": 3,
                }
            ),
            self._make_mock_bq_row(
                {
                    "row_count": 10,
                    "null_count": 0,
                    "unique_count": 4,
                    "value": "c",
                    "cnt": 2,
                }
            ),
            self._make_mock_bq_row(
                {
                    "row_count": 10,
                    "null_count": 0,
                    "unique_count": 4,
                    "value": "d",
                    "cnt": 1,
                }
            ),
        ]
        job = self._make_mock_job(rows)

        mock_config = MagicMock()
        mock_config.offline_store.billing_project_id = "proj"
        mock_config.offline_store.project_id = "proj"
        mock_config.offline_store.location = "US"

        with patch(
            "feast.infra.offline_stores.bigquery._get_bigquery_client"
        ) as mock_client:
            mock_client.return_value.query.return_value = job
            result = _bq_categorical_stats(
                mock_config,
                "t",
                "cat_col",
                "1=1",
                top_n=10,
            )

        expected = expected_categorical_stats()
        assert_categorical_correctness(result, expected, "bq_categorical")

    def test_multiple_features(self):
        from unittest.mock import MagicMock, patch

        from feast.infra.offline_stores.bigquery import _bq_numeric_stats

        row_data = {
            "_row_count": 10,
            "c0_nn": 10,
            "c0_avg": 5.5,
            "c0_stddev": 3.03,
            "c0_min": 1.0,
            "c0_max": 10.0,
            "c0_p50": 5.5,
            "c0_p75": 7.75,
            "c0_p90": 9.1,
            "c0_p95": 9.55,
            "c0_p99": 9.91,
            "c1_nn": 5,
            "c1_avg": 5.0,
            "c1_stddev": 3.16,
            "c1_min": 1.0,
            "c1_max": 9.0,
            "c1_p50": 5.0,
            "c1_p75": 7.0,
            "c1_p90": 8.6,
            "c1_p95": 8.8,
            "c1_p99": 8.96,
        }
        stats_job = self._make_mock_job([self._make_mock_bq_row(row_data)])
        hist_job = self._make_mock_job(
            [self._make_mock_bq_row({"bucket": i + 1, "cnt": 2}) for i in range(5)]
        )

        call_count = [0]

        def mock_query(sql, *args, **kwargs):
            call_count[0] += 1
            return stats_job if call_count[0] == 1 else hist_job

        mock_config = MagicMock()
        mock_config.offline_store.billing_project_id = "p"
        mock_config.offline_store.project_id = "p"
        mock_config.offline_store.location = "US"

        with patch(
            "feast.infra.offline_stores.bigquery._get_bigquery_client"
        ) as mock_client:
            mock_client.return_value.query = mock_query
            results = _bq_numeric_stats(
                mock_config,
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
