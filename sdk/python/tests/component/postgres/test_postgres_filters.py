from feast.filter_models import ComparisonFilter, CompoundFilter
from feast.infra.online_stores.postgres_online_store.postgres import (
    PostgresFilterTranslator,
)


class TestPostgresFilterTranslatorEmptyCompound:
    def _filter_with_empty_group(self):
        return CompoundFilter(
            type="and",
            filters=[
                ComparisonFilter(type="eq", key="title", value="Title 1"),
                CompoundFilter(type="or", filters=[]),
            ],
        )

    def test_postgres_skips_empty_nested_group(self):
        clause, params = PostgresFilterTranslator("t", alias="t1").translate(
            self._filter_with_empty_group()
        )
        assert params == ["title", "Title 1"]
        assert clause.as_string(None) == (
            '(t1.entity_key IN (SELECT entity_key FROM "t" '
            'WHERE feature_name = %s AND "value_text" = %s))'
        )

    def test_postgres_only_empty_groups(self):
        f = CompoundFilter(
            type="or",
            filters=[CompoundFilter(type="and", filters=[])],
        )
        clause, params = PostgresFilterTranslator("t").translate(f)
        assert clause.as_string(None) == ""
        assert params == []
