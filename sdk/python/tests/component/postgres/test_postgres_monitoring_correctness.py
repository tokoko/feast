"""Monitoring metrics computed by the PostgreSQL offline store match a known dataset."""

import shutil
from datetime import datetime, timezone

import psycopg
import pytest
from testcontainers.postgres import PostgresContainer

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


@pytest.mark.skipif(not shutil.which("docker"), reason="Docker not available")
class TestPostgresComputeCorrectness:
    """Test PostgreSQL SQL helpers produce correct metric values."""

    @pytest.fixture(scope="class")
    def postgres_dsn(self):
        with PostgresContainer(
            "postgres:16",
            username="root",
            password="testpass",  # pragma: allowlist secret
            dbname="test",
        ) as container:
            yield container.get_connection_url(driver=None)

    @pytest.fixture(autouse=True)
    def setup_pg(self, postgres_dsn):
        self.conn = psycopg.connect(postgres_dsn, autocommit=True)

        self.conn.execute("DROP TABLE IF EXISTS feast_test_monitoring_correctness")
        self.conn.execute("""
            CREATE TABLE feast_test_monitoring_correctness (
                event_timestamp TIMESTAMPTZ,
                numeric_col DOUBLE PRECISION,
                numeric_with_nulls DOUBLE PRECISION,
                categorical_col TEXT
            )
        """)

        ts = datetime(2025, 1, 15, 12, 0, 0, tzinfo=timezone.utc)
        for i in range(ROW_COUNT):
            n_val = NUMERIC_VALUES[i]
            n_null = NUMERIC_WITH_NULLS[i]
            c_val = CATEGORICAL_VALUES[i]
            self.conn.execute(
                "INSERT INTO feast_test_monitoring_correctness VALUES (%s, %s, %s, %s)",
                (ts, n_val, n_null, c_val),
            )
        yield
        self.conn.execute("DROP TABLE IF EXISTS feast_test_monitoring_correctness")
        self.conn.close()

    def test_numeric_stats(self):
        from feast.infra.offline_stores.contrib.postgres_offline_store.postgres import (
            _sql_numeric_stats,
        )

        results = _sql_numeric_stats(
            self.conn,
            "feast_test_monitoring_correctness",
            ["numeric_col"],
            "1=1",
            histogram_bins=5,
        )

        assert len(results) == 1
        expected = expected_numeric_stats()
        assert_numeric_correctness(results[0], expected, "pg_numeric")
        assert_histogram_correctness(results[0], "pg_numeric", expected_bins=5)

    def test_numeric_stats_with_nulls(self):
        from feast.infra.offline_stores.contrib.postgres_offline_store.postgres import (
            _sql_numeric_stats,
        )

        results = _sql_numeric_stats(
            self.conn,
            "feast_test_monitoring_correctness",
            ["numeric_with_nulls"],
            "1=1",
            histogram_bins=5,
        )

        expected = expected_numeric_with_nulls_stats()
        assert_numeric_correctness(results[0], expected, "pg_numeric_nulls")

    def test_numeric_multiple_features(self):
        from feast.infra.offline_stores.contrib.postgres_offline_store.postgres import (
            _sql_numeric_stats,
        )

        results = _sql_numeric_stats(
            self.conn,
            "feast_test_monitoring_correctness",
            ["numeric_col", "numeric_with_nulls"],
            "1=1",
            histogram_bins=5,
        )

        assert len(results) == 2
        assert results[0]["mean"] == pytest.approx(5.5, abs=1e-4)
        assert results[1]["mean"] == pytest.approx(5.0, abs=1e-4)

    def test_categorical_stats(self):
        from feast.infra.offline_stores.contrib.postgres_offline_store.postgres import (
            _sql_categorical_stats,
        )

        result = _sql_categorical_stats(
            self.conn,
            "feast_test_monitoring_correctness",
            "categorical_col",
            "1=1",
            top_n=10,
        )

        expected = expected_categorical_stats()
        assert_categorical_correctness(result, expected, "pg_categorical")

    def test_categorical_all_nulls(self):
        from feast.infra.offline_stores.contrib.postgres_offline_store.postgres import (
            _sql_categorical_stats,
        )

        result = _sql_categorical_stats(
            self.conn,
            "(SELECT NULL::text AS cat_col FROM generate_series(1, 2))",
            "cat_col",
            "1=1",
            top_n=10,
        )

        assert result["row_count"] == 2
        assert result["null_count"] == 2
        assert result["null_rate"] == 1.0
        assert result["histogram"]["values"] == []
        assert result["histogram"]["unique_count"] == 0
        assert result["histogram"]["other_count"] == 0

    def test_categorical_no_rows(self):
        from feast.infra.offline_stores.contrib.postgres_offline_store.postgres import (
            _sql_categorical_stats,
        )
        from feast.monitoring.monitoring_utils import empty_categorical_metric

        result = _sql_categorical_stats(
            self.conn,
            "feast_test_monitoring_correctness",
            "categorical_col",
            "1=0",
            top_n=10,
        )

        assert result == empty_categorical_metric("categorical_col")
