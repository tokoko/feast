"""Monitoring metrics computed by the DuckDB offline store match a known dataset.

Also checks that DuckDB, Dask and MetricsCalculator agree with each other.
"""

from datetime import datetime

import pyarrow as pa
import pytest

from tests.utils.monitoring_golden import (
    CATEGORICAL_VALUES,
    NUMERIC_VALUES,
    NUMERIC_WITH_NULLS,
    ROW_COUNT,
    assert_categorical_correctness,
    assert_histogram_correctness,
    assert_numeric_correctness,
    expected_categorical_stats,
    expected_numeric_stats,
    expected_numeric_with_nulls_stats,
)


class TestDuckDBComputeCorrectness:
    """Test DuckDB SQL helper functions produce correct metric values."""

    @pytest.fixture(autouse=True)
    def setup_duckdb(self):
        duckdb = pytest.importorskip("duckdb")
        self.conn = duckdb.connect()

        self.conn.execute("""
            CREATE TABLE test_data (
                event_timestamp TIMESTAMP,
                numeric_col DOUBLE,
                numeric_with_nulls DOUBLE,
                categorical_col VARCHAR
            )
        """)

        ts = datetime(2025, 1, 15, 12, 0, 0)
        for i in range(ROW_COUNT):
            n_val = NUMERIC_VALUES[i]
            n_null = NUMERIC_WITH_NULLS[i]
            c_val = CATEGORICAL_VALUES[i]
            n_null_sql = f"{n_null}" if n_null is not None else "NULL"
            self.conn.execute(
                f"INSERT INTO test_data VALUES "
                f"(TIMESTAMP '{ts.strftime('%Y-%m-%d %H:%M:%S')}', "
                f"{n_val}, {n_null_sql}, '{c_val}')"
            )
        yield
        self.conn.close()

    def test_numeric_stats_basic(self):
        from feast.infra.offline_stores.duckdb import _duckdb_numeric_stats

        results = _duckdb_numeric_stats(
            self.conn,
            "test_data",
            ["numeric_col"],
            "1=1",
            histogram_bins=5,
        )

        assert len(results) == 1
        result = results[0]
        expected = expected_numeric_stats()
        assert_numeric_correctness(result, expected, "duckdb_numeric")
        assert_histogram_correctness(result, "duckdb_numeric", expected_bins=5)

    def test_numeric_stats_with_nulls(self):
        from feast.infra.offline_stores.duckdb import _duckdb_numeric_stats

        results = _duckdb_numeric_stats(
            self.conn,
            "test_data",
            ["numeric_with_nulls"],
            "1=1",
            histogram_bins=5,
        )

        assert len(results) == 1
        result = results[0]
        expected = expected_numeric_with_nulls_stats()
        assert_numeric_correctness(result, expected, "duckdb_numeric_nulls")
        assert_histogram_correctness(result, "duckdb_numeric_nulls", expected_bins=5)

    def test_numeric_multiple_features(self):
        from feast.infra.offline_stores.duckdb import _duckdb_numeric_stats

        results = _duckdb_numeric_stats(
            self.conn,
            "test_data",
            ["numeric_col", "numeric_with_nulls"],
            "1=1",
            histogram_bins=5,
        )

        assert len(results) == 2
        assert results[0]["feature_name"] == "numeric_col"
        assert results[1]["feature_name"] == "numeric_with_nulls"
        assert results[0]["mean"] == pytest.approx(5.5, abs=1e-4)
        assert results[1]["mean"] == pytest.approx(5.0, abs=1e-4)
        assert results[0]["null_count"] == 0
        assert results[1]["null_count"] == 5

    def test_categorical_stats(self):
        from feast.infra.offline_stores.duckdb import _duckdb_categorical_stats

        result = _duckdb_categorical_stats(
            self.conn,
            "test_data",
            "categorical_col",
            "1=1",
            top_n=10,
        )

        expected = expected_categorical_stats()
        assert_categorical_correctness(result, expected, "duckdb_categorical")

    def test_categorical_top_n_truncation(self):
        from feast.infra.offline_stores.duckdb import _duckdb_categorical_stats

        result = _duckdb_categorical_stats(
            self.conn,
            "test_data",
            "categorical_col",
            "1=1",
            top_n=2,
        )

        assert len(result["histogram"]["values"]) == 2
        assert result["histogram"]["other_count"] > 0
        total = (
            sum(e["count"] for e in result["histogram"]["values"])
            + result["histogram"]["other_count"]
        )
        assert total == 10

    def test_categorical_all_nulls(self):
        from feast.infra.offline_stores.duckdb import _duckdb_categorical_stats

        self.conn.execute("CREATE TABLE all_nulls (cat_col VARCHAR)")
        self.conn.execute("INSERT INTO all_nulls VALUES (NULL), (NULL)")

        result = _duckdb_categorical_stats(
            self.conn, "all_nulls", "cat_col", "1=1", top_n=10
        )

        assert result["row_count"] == 2
        assert result["null_count"] == 2
        assert result["null_rate"] == 1.0
        assert result["histogram"]["values"] == []
        assert result["histogram"]["unique_count"] == 0
        assert result["histogram"]["other_count"] == 0

    def test_histogram_bin_edges_cover_range(self):
        from feast.infra.offline_stores.duckdb import _duckdb_numeric_histogram

        hist = _duckdb_numeric_histogram(
            self.conn,
            "test_data",
            "numeric_col",
            "1=1",
            bins=5,
            min_val=1.0,
            max_val=10.0,
        )

        assert hist["bins"][0] == pytest.approx(1.0, abs=1e-6)
        assert hist["bins"][-1] == pytest.approx(10.0, abs=0.1)
        assert sum(hist["counts"]) == 10
        assert hist["bin_width"] == pytest.approx(1.8, abs=0.01)

    def test_histogram_single_value(self):
        from feast.infra.offline_stores.duckdb import _duckdb_numeric_histogram

        self.conn.execute("""
            CREATE TABLE single_val (event_timestamp TIMESTAMP, v DOUBLE)
        """)
        self.conn.execute(
            "INSERT INTO single_val VALUES (TIMESTAMP '2025-01-15 12:00:00', 42.0)"
        )

        hist = _duckdb_numeric_histogram(
            self.conn,
            "single_val",
            "v",
            "1=1",
            bins=5,
            min_val=42.0,
            max_val=42.0,
        )

        assert hist["counts"] == [1]
        assert hist["bin_width"] == 0.0

    def test_empty_table(self):
        from feast.infra.offline_stores.duckdb import _duckdb_numeric_stats

        self.conn.execute("""
            CREATE TABLE empty_tbl (event_timestamp TIMESTAMP, v DOUBLE)
        """)
        results = _duckdb_numeric_stats(
            self.conn,
            "empty_tbl",
            ["v"],
            "1=1",
            histogram_bins=5,
        )

        assert len(results) == 1
        assert results[0]["row_count"] == 0
        assert results[0]["mean"] is None
        assert results[0]["histogram"] is None

    def test_stddev_with_single_row(self):
        from feast.infra.offline_stores.duckdb import _duckdb_numeric_stats

        self.conn.execute("""
            CREATE TABLE one_row (event_timestamp TIMESTAMP, v DOUBLE)
        """)
        self.conn.execute(
            "INSERT INTO one_row VALUES (TIMESTAMP '2025-01-15 12:00:00', 7.0)"
        )
        results = _duckdb_numeric_stats(
            self.conn,
            "one_row",
            ["v"],
            "1=1",
            histogram_bins=5,
        )

        assert results[0]["mean"] == pytest.approx(7.0)
        assert results[0]["min_val"] == 7.0
        assert results[0]["max_val"] == 7.0
        # STDDEV_SAMP of a single value is NULL
        assert results[0]["stddev"] is None

    def test_large_dataset_percentiles(self):
        from feast.infra.offline_stores.duckdb import _duckdb_numeric_stats

        self.conn.execute("""
            CREATE TABLE large_tbl (event_timestamp TIMESTAMP, v DOUBLE)
        """)
        for i in range(1, 1001):
            self.conn.execute(
                f"INSERT INTO large_tbl VALUES "
                f"(TIMESTAMP '2025-01-15 12:00:00', {float(i)})"
            )

        results = _duckdb_numeric_stats(
            self.conn,
            "large_tbl",
            ["v"],
            "1=1",
            histogram_bins=10,
        )

        r = results[0]
        assert r["mean"] == pytest.approx(500.5, abs=0.1)
        assert r["min_val"] == 1.0
        assert r["max_val"] == 1000.0
        assert r["p50"] == pytest.approx(500.5, abs=5.0)
        assert r["p90"] == pytest.approx(900.0, abs=10.0)
        assert r["p99"] == pytest.approx(990.0, abs=10.0)
        assert_histogram_correctness(r, "duckdb_large", expected_bins=10)


class TestCrossBackendConsistency:
    """Verify that DuckDB, Dask, and MetricsCalculator produce
    consistent results for the same dataset."""

    def test_numeric_mean_matches_across_backends(self):
        duckdb = pytest.importorskip("duckdb")
        from feast.infra.offline_stores.dask import _dask_compute_numeric_metrics
        from feast.infra.offline_stores.duckdb import _duckdb_numeric_stats
        from feast.monitoring.metrics_calculator import MetricsCalculator

        calc = MetricsCalculator(histogram_bins=5, top_n=10)
        arr = pa.array(NUMERIC_VALUES, type=pa.float64())
        pyarrow_result = calc.compute_numeric(arr)

        col = pa.chunked_array([arr])
        dask_result = _dask_compute_numeric_metrics(col, histogram_bins=5)

        conn = duckdb.connect()
        conn.execute("CREATE TABLE consistency_test (v DOUBLE)")
        for v in NUMERIC_VALUES:
            conn.execute(f"INSERT INTO consistency_test VALUES ({v})")

        duckdb_results = _duckdb_numeric_stats(
            conn,
            "consistency_test",
            ["v"],
            "1=1",
            histogram_bins=5,
        )
        conn.close()

        duckdb_result = duckdb_results[0]

        assert pyarrow_result["mean"] == pytest.approx(dask_result["mean"], abs=1e-6)
        assert pyarrow_result["mean"] == pytest.approx(duckdb_result["mean"], abs=1e-6)
        assert dask_result["mean"] == pytest.approx(duckdb_result["mean"], abs=1e-6)

        assert pyarrow_result["stddev"] == pytest.approx(
            dask_result["stddev"], abs=0.01
        )
        assert pyarrow_result["stddev"] == pytest.approx(
            duckdb_result["stddev"], abs=0.01
        )

        assert pyarrow_result["min_val"] == dask_result["min_val"]
        assert pyarrow_result["min_val"] == duckdb_result["min_val"]
        assert pyarrow_result["max_val"] == dask_result["max_val"]
        assert pyarrow_result["max_val"] == duckdb_result["max_val"]

    def test_categorical_unique_count_matches(self):
        duckdb = pytest.importorskip("duckdb")
        from feast.infra.offline_stores.dask import (
            _dask_compute_categorical_metrics,
        )
        from feast.infra.offline_stores.duckdb import _duckdb_categorical_stats
        from feast.monitoring.metrics_calculator import MetricsCalculator

        calc = MetricsCalculator(histogram_bins=5, top_n=10)
        arr = pa.array(CATEGORICAL_VALUES, type=pa.string())
        pyarrow_result = calc.compute_categorical(arr)

        col = pa.chunked_array([arr])
        dask_result = _dask_compute_categorical_metrics(col, top_n=10)

        conn = duckdb.connect()
        conn.execute("CREATE TABLE cat_consistency (v VARCHAR)")
        for v in CATEGORICAL_VALUES:
            conn.execute(f"INSERT INTO cat_consistency VALUES ('{v}')")

        duckdb_result = _duckdb_categorical_stats(
            conn,
            "cat_consistency",
            "v",
            "1=1",
            top_n=10,
        )
        conn.close()

        assert (
            pyarrow_result["histogram"]["unique_count"]
            == dask_result["histogram"]["unique_count"]
            == duckdb_result["histogram"]["unique_count"]
            == 4
        )

        pyarrow_top = pyarrow_result["histogram"]["values"][0]
        dask_top = dask_result["histogram"]["values"][0]
        duckdb_top = duckdb_result["histogram"]["values"][0]
        assert pyarrow_top["value"] == dask_top["value"] == duckdb_top["value"] == "a"
        assert pyarrow_top["count"] == dask_top["count"] == duckdb_top["count"] == 4

    def test_null_rate_matches_across_backends(self):
        duckdb = pytest.importorskip("duckdb")
        from feast.infra.offline_stores.dask import _dask_compute_numeric_metrics
        from feast.infra.offline_stores.duckdb import _duckdb_numeric_stats
        from feast.monitoring.metrics_calculator import MetricsCalculator

        calc = MetricsCalculator(histogram_bins=5, top_n=10)
        arr = pa.array(NUMERIC_WITH_NULLS, type=pa.float64())
        pyarrow_result = calc.compute_numeric(arr)

        col = pa.chunked_array([arr])
        dask_result = _dask_compute_numeric_metrics(col, histogram_bins=5)

        conn = duckdb.connect()
        conn.execute("CREATE TABLE null_consistency (v DOUBLE)")
        for v in NUMERIC_WITH_NULLS:
            val = f"{v}" if v is not None else "NULL"
            conn.execute(f"INSERT INTO null_consistency VALUES ({val})")

        duckdb_results = _duckdb_numeric_stats(
            conn,
            "null_consistency",
            ["v"],
            "1=1",
            histogram_bins=5,
        )
        conn.close()

        assert pyarrow_result["null_rate"] == pytest.approx(0.5, abs=1e-6)
        assert dask_result["null_rate"] == pytest.approx(0.5, abs=1e-6)
        assert duckdb_results[0]["null_rate"] == pytest.approx(0.5, abs=1e-6)
