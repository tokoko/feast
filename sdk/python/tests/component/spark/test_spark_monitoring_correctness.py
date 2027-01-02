"""Monitoring metrics computed by the Spark offline store match a known dataset.

The SparkSession is mocked. Tests on a real one are in test_monitoring_compute.py.
"""

from tests.utils.monitoring_golden import (
    assert_categorical_correctness,
    expected_categorical_stats,
)


class TestSparkComputeMockedCorrectness:
    """Unit tests for Spark SQL monitoring logic using mocked SparkSession and real Row objects."""

    def test_categorical_stats(self):
        from unittest.mock import MagicMock

        from pyspark.sql import Row

        from feast.infra.offline_stores.contrib.spark_offline_store.spark import (
            _spark_sql_categorical_stats,
        )

        mock_spark = MagicMock()
        mock_counts = MagicMock()
        mock_counts.collect.return_value = [Row(10, 0, 4)]
        mock_top = MagicMock()
        mock_top.collect.return_value = [
            Row("a", 4),
            Row("b", 3),
            Row("c", 2),
            Row("d", 1),
        ]
        mock_spark.sql.side_effect = lambda q: (
            mock_counts if "COUNT(DISTINCT" in q else mock_top
        )

        result = _spark_sql_categorical_stats(
            mock_spark,
            "feast_test_monitoring",
            "categorical_col",
            "1=1",
            top_n=10,
        )

        expected = expected_categorical_stats()
        assert_categorical_correctness(result, expected, "spark_categorical")

    def test_categorical_all_nulls(self):
        from unittest.mock import MagicMock

        from pyspark.sql import Row

        from feast.infra.offline_stores.contrib.spark_offline_store.spark import (
            _spark_sql_categorical_stats,
        )

        mock_spark = MagicMock()
        mock_res = MagicMock()
        mock_res.collect.return_value = [Row(100, 100, 0)]
        mock_spark.sql.return_value = mock_res

        result = _spark_sql_categorical_stats(
            mock_spark,
            "feast_test_monitoring",
            "cat_col",
            "1=1",
            top_n=10,
        )

        assert result["row_count"] == 100
        assert result["null_count"] == 100
        assert result["null_rate"] == 1.0
        assert result["histogram"]["unique_count"] == 0
        assert result["histogram"]["values"] == []
        assert result["histogram"]["other_count"] == 0
        assert mock_spark.sql.call_count == 1
