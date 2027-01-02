"""
Transport-neutral implementation of the offline server.

``OfflineStoreService`` resolves the objects named in a request, authorizes the
caller and delegates to the configured offline store. It takes plain command
dictionaries and Arrow tables, so that the Arrow Flight server
(``feast.offline_server``) and the HTTP server (``feast.offline_http_server``)
share one implementation and one set of permission checks.
"""

import copy
import logging
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Union, cast

import pandas as pd
import pyarrow as pa
from google.protobuf.json_format import Parse

from feast import FeatureStore, FeatureView, utils
from feast.data_source import DataSource
from feast.errors import (
    DataSourceObjectNotFoundException,
    FeastPermissionError,
    FeatureViewNotFoundException,
)
from feast.feature_logging import FeatureServiceLoggingSource
from feast.feature_view import DUMMY_ENTITY_NAME
from feast.infra.offline_stores.offline_store import RetrievalJob
from feast.infra.offline_stores.offline_utils import (
    get_offline_store_from_config,
    resolve_offline_write_view,
)
from feast.permissions.action import AuthzedAction
from feast.permissions.security_manager import assert_permissions
from feast.protos.feast.core.DataSource_pb2 import DataSource as DataSourceProto
from feast.saved_dataset import SavedDatasetStorage

logger = logging.getLogger(__name__)


def assert_historical_features_authorized(
    store: FeatureStore, project: str, feature_views: list, entity_df: Any
) -> None:
    for feature_view in feature_views:
        assert_permissions(resource=feature_view, actions=[AuthzedAction.READ_OFFLINE])

    # A SQL-string entity_df is executed by the offline store under its own
    # warehouse credentials and is not constrained to the requested feature
    # views' sources. It is therefore a privileged capability: disabled unless
    # explicitly enabled, and then restricted to admin-level (project UPDATE)
    # callers rather than any single READ_OFFLINE grant.
    if isinstance(entity_df, str):
        if not store.config.offline_server.enable_sql_entity_df:
            raise FeastPermissionError(
                "SQL string entity_df is not enabled on this offline server. "
                "Set offline_server.enable_sql_entity_df: true in feature_store.yaml "
                "to allow it."
            )
        project_obj = store.registry.get_project(name=project, allow_cache=True)
        assert_permissions(resource=project_obj, actions=[AuthzedAction.UPDATE])


def extract_data_source_from_command(command: dict) -> DataSource:
    data_source_proto = DataSourceProto()
    Parse(command["data_source_proto"], data_source_proto)
    data_source = DataSource.from_proto(data_source_proto)
    logger.debug(f"Converted to DataSource {data_source}")
    return data_source


def resolve_authorized_data_source(store: FeatureStore, command: dict) -> DataSource:
    requested = extract_data_source_from_command(command)
    try:
        data_source = store.get_data_source(requested.name)
    except DataSourceObjectNotFoundException:
        data_source = requested
    assert_permissions(data_source, actions=[AuthzedAction.READ_OFFLINE])
    return data_source


def remove_dummies(fv: FeatureView) -> FeatureView:
    """
    Removes dummmy IDs from FeatureView instances created with FeatureView.from_proto
    """
    if DUMMY_ENTITY_NAME in fv.entities:
        fv.entities = []
        fv.entity_columns = []
    return fv


def _require(command: dict, *names: str) -> None:
    for name in names:
        assert name in command, f"{name} is a mandatory parameter"


def _parse_datetime(value: str) -> datetime:
    return utils.make_tzaware(datetime.fromisoformat(value))


class OfflineStoreService:
    """Authorizes and executes offline store operations for the offline servers."""

    def __init__(self, store: FeatureStore):
        self.store = store
        self.offline_store = get_offline_store_from_config(store.config.offline_store)
        self._read_apis: Dict[str, Callable[[dict, Optional[pa.Table]], pa.Table]] = {
            "get_historical_features": lambda command, table: (
                self.get_historical_features(command, table).to_arrow()
            ),
            "pull_all_from_table_or_query": lambda command, _: (
                self.pull_all_from_table_or_query(command).to_arrow()
            ),
            "pull_latest_from_table_or_query": lambda command, _: (
                self.pull_latest_from_table_or_query(command).to_arrow()
            ),
            "get_table_column_names_and_types_from_data_source": lambda command, _: (
                self.get_table_column_names_and_types_from_data_source(command)
            ),
        }
        self._write_apis: Dict[str, Callable[[dict, Optional[pa.Table]], None]] = {
            "offline_write_batch": self.offline_write_batch,
            "write_logged_features": self.write_logged_features,
            "persist": self.persist,
            "validate_data_source": lambda command, _: self.validate_data_source(
                command
            ),
        }

    def is_write_api(self, api: str) -> bool:
        return api in self._write_apis

    def read(
        self, api: str, command: dict, table: Optional[pa.Table] = None
    ) -> pa.Table:
        """Runs a read API and returns its result as an Arrow table.

        Args:
            api: The name of the offline store method
            command: The parameters of the call
            table: The entity dataframe, for the APIs that take one
        """
        if api not in self._read_apis:
            raise NotImplementedError(f"Unknown read API: {api}")
        return self._read_apis[api](command, table)

    def write(self, api: str, command: dict, table: Optional[pa.Table] = None) -> None:
        """Runs an API that returns no data.

        Args:
            api: The name of the offline store method
            command: The parameters of the call
            table: The rows to write, or the entity dataframe of a persisted retrieval
        """
        if api not in self._write_apis:
            raise NotImplementedError(f"Unknown write API: {api}")
        self._write_apis[api](command, table)

    def get_feature_view_by_name(
        self,
        fv_name: str,
        name_alias: Optional[str],
        project: str,
        join_key_map: Optional[Dict[str, str]] = None,
    ) -> FeatureView:
        """
        Retrieves a feature view of any type by name, including label views.

        Args:
            fv_name: Name of feature view
            name_alias: Alias to be applied to the projection of the registered view
            project: Feast project that this feature view belongs to
            join_key_map: The join key map of the client's projection. None for
                clients that do not send it.

        Returns:
            Returns either the specified feature view, or raises an exception if
            none is found
        """
        try:
            fv = self.store.registry.get_any_feature_view(name=fv_name, project=project)
        except FeatureViewNotFoundException:
            logger.error(
                f"Cannot find any FeatureView by name {fv_name} in project {project}"
            )
            raise
        if name_alias is not None:
            projection = None
            for fs in self.store.registry.list_feature_services(project=project):
                for p in fs.feature_view_projections:
                    if p.name == fv_name and p.name_alias == name_alias:
                        logger.debug(
                            f"Found matching FeatureService {fs.name} with projection {p}"
                        )
                        projection = copy.copy(p)
            # Services that were not applied and older model versions are not in that
            # list, and can use the same alias for other features.
            if projection is None:
                projection = copy.copy(fv.projection)
                projection.name_alias = name_alias
            else:
                utils._merge_projection_features(projection, fv.projection)
            fv = fv.with_projection(projection)
        # The alias alone does not say which join key map the client used: a
        # projection can remap join keys without an alias, and several feature
        # services can reuse one alias with different maps. Label views do not
        # support join key maps.
        if join_key_map is not None and isinstance(fv, FeatureView):
            fv = fv.with_join_key_map(join_key_map)
        return cast(FeatureView, fv)

    def list_feature_views_by_name(
        self,
        feature_view_names: List[str],
        name_aliases: List[Optional[str]],
        project: str,
        join_key_maps: Optional[List[Dict[str, str]]] = None,
    ) -> List[FeatureView]:
        return [
            remove_dummies(
                self.get_feature_view_by_name(
                    fv_name=fv_name,
                    name_alias=name_aliases[index],
                    project=project,
                    join_key_map=join_key_maps[index] if join_key_maps else None,
                )
            )
            for index, fv_name in enumerate(feature_view_names)
        ]

    def get_historical_features(
        self, command: dict, entity_table: Optional[pa.Table] = None
    ) -> RetrievalJob:
        _require(
            command,
            "feature_view_names",
            "name_aliases",
            "feature_refs",
            "project",
            "full_feature_names",
        )
        entity_df: Optional[Union[pd.DataFrame, str]] = None
        if entity_table is not None:
            entity_df = entity_table.to_pandas()
        elif command.get("entity_df_sql") is not None:
            entity_df = command["entity_df_sql"]

        project = command["project"]
        feature_views = self.list_feature_views_by_name(
            feature_view_names=command["feature_view_names"],
            name_aliases=command["name_aliases"],
            project=project,
            join_key_maps=command.get("join_key_maps"),
        )
        assert_historical_features_authorized(
            self.store, project, feature_views, entity_df
        )

        kwargs: Dict[str, Any] = {
            name: _parse_datetime(command[name])
            for name in ("start_date", "end_date")
            if command.get(name) is not None
        }
        return self.offline_store.get_historical_features(
            config=self.store.config,
            feature_views=feature_views,
            feature_refs=command["feature_refs"],
            entity_df=entity_df,  # type: ignore[arg-type]
            registry=self.store.registry,
            project=project,
            full_feature_names=command["full_feature_names"],
            **kwargs,
        )

    def pull_all_from_table_or_query(self, command: dict) -> RetrievalJob:
        _require(
            command,
            "data_source_name",
            "join_key_columns",
            "feature_name_columns",
            "timestamp_field",
            "start_date",
            "end_date",
        )
        data_source = self.store.get_data_source(command["data_source_name"])
        assert_permissions(data_source, actions=[AuthzedAction.READ_OFFLINE])

        return self.offline_store.pull_all_from_table_or_query(
            config=self.store.config,
            data_source=data_source,
            join_key_columns=command["join_key_columns"],
            feature_name_columns=command["feature_name_columns"],
            created_timestamp_column=command["created_timestamp_column"],
            timestamp_field=command["timestamp_field"],
            start_date=_parse_datetime(command["start_date"])
            if command["start_date"]
            else None,
            end_date=_parse_datetime(command["end_date"])
            if command["end_date"]
            else None,
        )

    def pull_latest_from_table_or_query(self, command: dict) -> RetrievalJob:
        _require(
            command,
            "data_source_name",
            "join_key_columns",
            "feature_name_columns",
            "timestamp_field",
            "start_date",
            "end_date",
        )
        data_source = self.store.get_data_source(command["data_source_name"])
        assert_permissions(resource=data_source, actions=[AuthzedAction.READ_OFFLINE])

        return self.offline_store.pull_latest_from_table_or_query(
            config=self.store.config,
            data_source=data_source,
            join_key_columns=command["join_key_columns"],
            feature_name_columns=command["feature_name_columns"],
            timestamp_field=command["timestamp_field"],
            created_timestamp_column=command["created_timestamp_column"],
            start_date=_parse_datetime(command["start_date"]),
            end_date=_parse_datetime(command["end_date"]),
        )

    def offline_write_batch(self, command: dict, table: Optional[pa.Table]) -> None:
        _require(command, "feature_view_names", "name_aliases")
        assert len(command["feature_view_names"]) == 1, (
            "feature_view_names list should only have one item"
        )
        assert len(command["name_aliases"]) == 1, (
            "name_aliases list should only have one item"
        )
        assert table is not None, "offline_write_batch needs a table to write"

        feature_views = self.list_feature_views_by_name(
            feature_view_names=command["feature_view_names"],
            name_aliases=command["name_aliases"],
            project=self.store.config.project,
        )
        assert len(feature_views) == 1, "incorrect feature view"
        self.offline_store.offline_write_batch(
            self.store.config,
            resolve_offline_write_view(
                cast(
                    FeatureView,
                    assert_permissions(
                        feature_views[0], actions=[AuthzedAction.WRITE_OFFLINE]
                    ),
                )
            ),
            table,
            # Progress callbacks can not cross the wire.
            None,
        )

    def write_logged_features(self, command: dict, table: Optional[pa.Table]) -> None:
        _require(command, "feature_service_name")
        assert table is not None, "write_logged_features needs a table to write"
        feature_service = self.store.get_feature_service(
            command["feature_service_name"]
        )
        assert feature_service.logging_config is not None, (
            "feature service must have logging_config set"
        )
        assert_permissions(
            resource=feature_service,
            actions=[AuthzedAction.WRITE_OFFLINE],
        )
        self.offline_store.write_logged_features(
            config=self.store.config,
            data=table,
            source=FeatureServiceLoggingSource(
                feature_service, self.store.config.project
            ),
            logging_config=feature_service.logging_config,
            registry=self.store.registry,
        )

    @staticmethod
    def _pull_parameters(command: dict) -> dict:
        if "retrieve_parameters" not in command:
            # Older clients send the source of the pull as the data_source_name, in
            # place of the destination. Persisting would overwrite the source.
            raise ValueError(
                f"The command to persist the result of {command['retrieve_func']} does "
                "not name its destination. Upgrade the Feast client."
            )
        return command["retrieve_parameters"]

    def persist(self, command: dict, entity_table: Optional[pa.Table] = None) -> None:
        _require(command, "retrieve_func", "data_source_name", "allow_overwrite")

        retrieve_func = command["retrieve_func"]
        if retrieve_func == "get_historical_features":
            job = self.get_historical_features(
                # Flight clients send these next to the parameters of persist itself.
                command.get("retrieve_parameters", command),
                entity_table,
            )
        elif retrieve_func == "pull_latest_from_table_or_query":
            job = self.pull_latest_from_table_or_query(self._pull_parameters(command))
        elif retrieve_func == "pull_all_from_table_or_query":
            job = self.pull_all_from_table_or_query(self._pull_parameters(command))
        else:
            raise NotImplementedError(f"Can not persist the result of {retrieve_func}")

        data_source = self.store.get_data_source(command["data_source_name"])
        assert_permissions(
            resource=data_source,
            actions=[AuthzedAction.WRITE_OFFLINE],
        )
        storage = SavedDatasetStorage.from_data_source(data_source)
        job.persist(storage, command["allow_overwrite"], command.get("timeout"))

    def validate_data_source(self, command: dict) -> None:
        data_source = resolve_authorized_data_source(self.store, command)
        logger.debug(f"Validating data source {data_source.name}")
        self.offline_store.validate_data_source(
            config=self.store.config,
            data_source=data_source,
        )

    def get_table_column_names_and_types_from_data_source(
        self, command: dict
    ) -> pa.Table:
        data_source = resolve_authorized_data_source(self.store, command)
        logger.debug(f"Fetching table columns metadata from {data_source.name}")
        column_names, types = zip(
            *data_source.get_table_column_names_and_types(self.store.config)
        )
        return pa.table({"name": column_names, "type": types})
