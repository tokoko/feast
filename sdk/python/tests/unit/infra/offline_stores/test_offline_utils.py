"""Tests for the SQL helpers that offline stores share."""

from feast.infra.offline_stores.offline_utils import (
    FeatureViewQueryContext,
    gather_all_entities,
)


def _make_fv_context(
    name: str,
    entities: list,
    timestamp_field: str = "event_timestamp",
    table_subquery: str = "`project.dataset.table`",
) -> FeatureViewQueryContext:
    return FeatureViewQueryContext(
        name=name,
        ttl=86400,
        entities=entities,
        features=["feature_a"],
        field_mapping={},
        timestamp_field=timestamp_field,
        created_timestamp_column=None,
        table_subquery=table_subquery,
        entity_selections=[f"{e} AS {e}" for e in entities],
        min_event_timestamp="2023-01-01T00:00:00",
        max_event_timestamp="2024-01-01T00:00:00",
        date_partition_column=None,
        timestamp_field_type=None,
    )


class TestGatherAllEntities:
    def test_single_feature_view(self):
        ctx = _make_fv_context("fv1", ["customer_id", "item_id"])
        assert gather_all_entities([ctx]) == ["customer_id", "item_id"]

    def test_multiple_views_overlapping_entities(self):
        ctx1 = _make_fv_context("fv1", ["customer_id", "item_id"])
        ctx2 = _make_fv_context("fv2", ["customer_id", "store_id"])
        result = gather_all_entities([ctx1, ctx2])
        # customer_id should appear only once; order is first-seen
        assert result == ["customer_id", "item_id", "store_id"]

    def test_multiple_views_disjoint_entities(self):
        ctx1 = _make_fv_context("fv1", ["driver_id"])
        ctx2 = _make_fv_context("fv2", ["customer_id"])
        result = gather_all_entities([ctx1, ctx2])
        assert result == ["driver_id", "customer_id"]

    def test_entityless_feature_view(self):
        ctx = _make_fv_context("fv1", [])
        assert gather_all_entities([ctx]) == []

    def test_empty_list(self):
        assert gather_all_entities([]) == []

    def test_preserves_insertion_order(self):
        ctx1 = _make_fv_context("fv1", ["z_entity", "a_entity"])
        ctx2 = _make_fv_context("fv2", ["a_entity", "m_entity"])
        result = gather_all_entities([ctx1, ctx2])
        assert result == ["z_entity", "a_entity", "m_entity"]
