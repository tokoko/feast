"""Helpers that run the operator engines' in-pod driver against local stores."""

import os
import tempfile
from datetime import datetime, timedelta

from feast import Entity, FeatureStore, FeatureView, FileSource, RepoConfig
from feast.driver_test_data import create_driver_hourly_stats_df
from feast.field import Field
from feast.infra.compute_engines.operator.launcher import run_materialization
from feast.infra.online_stores.sqlite import SqliteOnlineStoreConfig
from feast.types import Float32, Int64, ValueType


def make_store(
    data_dir: str, batch_engine=None
) -> tuple[FeatureStore, datetime, datetime]:
    end_date = datetime.now().replace(microsecond=0, second=0, minute=0)
    start_date = end_date - timedelta(days=15)

    driver_df = create_driver_hourly_stats_df([1001, 1002], start_date, end_date)
    path = os.path.join(data_dir, "driver_stats.parquet")
    driver_df.to_parquet(path=path, allow_truncated_timestamps=True)

    repo_kwargs = dict(
        project="operator_launcher_test",
        registry=os.path.join(data_dir, "registry.db"),
        provider="local",
        entity_key_serialization_version=3,
        online_store=SqliteOnlineStoreConfig(path=os.path.join(data_dir, "online.db")),
    )
    if batch_engine is not None:  # omit so RepoConfig defaults to the local engine
        repo_kwargs["batch_engine"] = batch_engine
    store = FeatureStore(config=RepoConfig(**repo_kwargs))

    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    fv = FeatureView(
        name="driver_hourly_stats",
        entities=[driver],
        ttl=timedelta(days=30),
        schema=[
            Field(name="conv_rate", dtype=Float32),
            Field(name="acc_rate", dtype=Float32),
            Field(name="avg_daily_trips", dtype=Int64),
        ],
        online=True,
        source=FileSource(
            name="driver_hourly_stats_source",
            path=path,
            timestamp_field="event_timestamp",
            created_timestamp_column="created",
        ),
    )
    store.apply([driver, fv])
    return store, start_date, end_date


def mat_config(fv_name: str, start: datetime, end: datetime) -> dict:
    return {
        "operation": "materialize",
        "tasks": [
            {
                "feature_view": fv_name,
                "start_time": start.isoformat(),
                "end_time": end.isoformat(),
            }
        ],
    }


def run_and_assert_materialized(batch_engine) -> None:
    with tempfile.TemporaryDirectory() as data_dir:
        store, start, end = make_store(data_dir, batch_engine=batch_engine)
        feast_config = store.config.model_dump(by_alias=True, mode="json")

        # This is exactly what the operator engines run inside the pod.
        run_materialization(feast_config, mat_config("driver_hourly_stats", start, end))

        # 1. Features were written to the online store.
        online = store.get_online_features(
            features=["driver_hourly_stats:conv_rate", "driver_hourly_stats:acc_rate"],
            entity_rows=[{"driver_id": 1001}],
        ).to_dict()
        assert online["conv_rate"][0] is not None
        assert online["acc_rate"][0] is not None

        # 2. Registry materialization interval was committed.
        fv = store.get_feature_view("driver_hourly_stats")
        assert len(fv.materialization_intervals) >= 1
