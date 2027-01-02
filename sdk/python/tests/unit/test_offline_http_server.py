from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import jwt
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
import urllib3
from fastapi import FastAPI, Request, Response
from fastapi.responses import StreamingResponse
from fastapi.testclient import TestClient

from feast import (
    Entity,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    feature_server,
    offline_http_server,
)
from feast.arrow_http import (
    ARROW_STREAM_MEDIA_TYPE,
    ChunkSink,
    TableStream,
    read_request_table,
)
from feast.data_source import DataSource
from feast.errors import (
    AuthorizationUnavailableError,
    FeastPermissionError,
    FeatureViewNotFoundException,
)
from feast.infra.offline_stores.remote import (
    RemoteOfflineStore,
    RemoteOfflineStoreConfig,
)
from feast.infra.offline_stores.remote_http import OfflineHttpClient
from feast.permissions.action import AuthzedAction
from feast.permissions.auth_model import NoAuthConfig
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.permissions.security_manager import no_security_manager
from feast.permissions.user import User
from feast.repo_config import RepoConfig
from feast.types import Float64, Int64
from feast.value_type import ValueType
from tests.utils.offline_server_utils import serve_app, serve_offline

NOW = datetime.now(tz=timezone.utc).replace(microsecond=0)


def _repo_config(tmp_path, offline_store, **kwargs) -> RepoConfig:
    return RepoConfig(
        project="offline_http",
        registry=str(tmp_path / "registry.db"),
        provider="local",
        online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
        offline_store=offline_store,
        entity_key_serialization_version=3,
        repo_path=str(tmp_path),
        **kwargs,
    )


def _remote_store(tmp_path, port) -> FeatureStore:
    return FeatureStore(
        config=_repo_config(
            tmp_path,
            RemoteOfflineStoreConfig(
                type="remote", transport="http", host="localhost", port=port
            ),
        )
    )


def _client(port, retries=0) -> OfflineHttpClient:
    return OfflineHttpClient(
        "http", "localhost", port, NoAuthConfig(), connection_retries=retries
    )


@pytest.fixture
def store(tmp_path):
    def source(name) -> FileSource:
        path = str(tmp_path / f"{name}.parquet")
        pd.DataFrame(
            {
                "driver_id": [1, 2],
                "rate": [0.1, 0.2],
                "event_timestamp": [NOW - timedelta(hours=1)] * 2,
            }
        ).to_parquet(path)
        return FileSource(name=name, path=path, timestamp_field="event_timestamp")

    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    view = FeatureView(
        name="driver_stats",
        entities=[driver],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="rate", dtype=Float64),
        ],
        source=source("driver_source"),
    )
    store = FeatureStore(config=_repo_config(tmp_path, {"type": "file"}))
    store.apply([driver, view, source("destination")])
    return store


@pytest.fixture
def remote_store(store, tmp_path):
    with serve_offline(store, "http") as port:
        yield _remote_store(tmp_path, port)


def _pull_latest(remote_store):
    return RemoteOfflineStore.pull_latest_from_table_or_query(
        config=remote_store.config,
        data_source=remote_store.get_data_source("driver_source"),
        join_key_columns=["driver_id"],
        feature_name_columns=["rate"],
        timestamp_field="event_timestamp",
        created_timestamp_column=None,
        start_date=NOW - timedelta(days=1),
        end_date=NOW,
    )


def test_pull_all_without_dates(remote_store):
    table = RemoteOfflineStore.pull_all_from_table_or_query(
        config=remote_store.config,
        data_source=remote_store.get_data_source("driver_source"),
        join_key_columns=["driver_id"],
        feature_name_columns=["rate"],
        timestamp_field="event_timestamp",
    ).to_arrow()
    assert sorted(table["driver_id"].to_pylist()) == [1, 2]


def test_offline_write_batch_with_a_progress_callback(remote_store, tmp_path):
    RemoteOfflineStore.offline_write_batch(
        remote_store.config,
        remote_store.get_feature_view("driver_stats"),
        pa.table(
            {
                "driver_id": pa.array([3], pa.int64()),
                "rate": pa.array([0.3], pa.float64()),
                "event_timestamp": pa.array([NOW], pa.timestamp("us", tz="UTC")),
            }
        ),
        progress=lambda _: None,
    )
    path = tmp_path / "driver_source.parquet"
    assert b"feast.parameters" not in (pq.read_schema(path).metadata or {})
    written = pd.read_parquet(path)
    assert sorted(written["driver_id"]) == [1, 2, 3]


def test_data_source_apis(remote_store):
    source = remote_store.get_data_source("driver_source")
    offline_store = RemoteOfflineStore()
    offline_store.validate_data_source(remote_store.config, source)
    columns = dict(
        offline_store.get_table_column_names_and_types_from_data_source(
            remote_store.config, source
        )
    )
    assert set(columns) == {"driver_id", "rate", "event_timestamp"}


def test_endpoints_work_next_to_the_feature_server(store, tmp_path):
    """One app can serve both, and keeps the error mapping of the offline client."""
    offline_http_server.init_auth(store)
    app = feature_server.get_app(store)
    app.include_router(offline_http_server.get_offline_router(store))

    with serve_app(app) as port:
        assert requests.get(f"http://localhost:{port}/health").status_code == 200
        remote_store = _remote_store(tmp_path, port)
        assert _pull_latest(remote_store).to_arrow().num_rows == 2
        with pytest.raises(FeatureViewNotFoundException, match="missing"):
            RemoteOfflineStore.offline_write_batch(
                remote_store.config,
                FeatureView(name="missing", source=FileSource(path="missing")),
                pa.table({"x": [1]}),
                progress=None,
            )


def test_invalid_parameters_are_rejected(store):
    offline_http_server.init_auth(store)
    client = TestClient(offline_http_server.get_app(store))
    arrow = {"Content-Type": ARROW_STREAM_MEDIA_TYPE}
    table = pa.table({"x": [1]})

    def status(api, **kwargs) -> int:
        return client.post(f"/offline/{api}", **kwargs).status_code

    assert status("get_historical_features", json={}) == 422
    assert status("get_historical_features", content=b"nope", headers=arrow) == 422
    body = b"".join(TableStream(table, '{"project": 1}'))
    assert status("get_historical_features", content=body, headers=arrow) == 422
    # The table does not have parameters, or there is no table at all.
    body = b"".join(TableStream(table))
    assert status("offline_write_batch", content=body, headers=arrow) == 422
    assert status("offline_write_batch", json={}) == 415
    assert client.get("/openapi.json").status_code == 200


@pytest.mark.parametrize("engine", ["feast", "opa"])
def test_requests_are_authenticated_and_authorized(store, tmp_path, engine):
    """Denies requests without a token, and users that no permission covers."""
    pytest.importorskip("kubernetes")
    auth = {"type": "kubernetes"}
    if engine == "opa":
        auth["authorization"] = {"type": "opa", "url": "http://opa.invalid/allow"}
    config = _repo_config(tmp_path, {"type": "file"}, auth=auth)

    def opa_decision(self, user, project, resources, actions):
        if user.username == "unlucky":
            raise AuthorizationUnavailableError()
        return [user.username == "reader"] * len(resources)

    store.apply(
        Permission(
            name="read_sources",
            types=[DataSource],
            policy=RoleBasedPolicy(roles=["reader"]),
            actions=[AuthzedAction.READ_OFFLINE],
        )
    )
    secured = FeatureStore(config=config)

    async def parse(self, access_token):
        name = jwt.decode(access_token, options={"verify_signature": False})["sub"]
        return User(username=name, roles=[name], groups=[], namespaces=[])

    body = {
        "data_source_name": "driver_source",
        "join_key_columns": ["driver_id"],
        "feature_name_columns": ["rate"],
        "timestamp_field": "event_timestamp",
        "start_date": (NOW - timedelta(days=1)).isoformat(),
        "end_date": NOW.isoformat(),
    }

    def status(user=None) -> int:
        headers = {}
        if user:
            token = jwt.encode({"sub": user}, "k" * 32, algorithm="HS256")
            headers["Authorization"] = f"Bearer {token}"
        return client.post(
            "/offline/pull_latest_from_table_or_query", json=body, headers=headers
        ).status_code

    with (
        patch(
            "feast.permissions.auth.kubernetes_token_parser.KubernetesTokenParser.__init__",
            return_value=None,
        ),
        patch(
            "feast.permissions.auth.kubernetes_token_parser.KubernetesTokenParser.user_details_from_access_token",
            parse,
        ),
        patch("feast.permissions.authorizer.OpaAuthorizer.permitted", opa_decision),
    ):
        offline_http_server.init_auth(secured)
        try:
            client = TestClient(offline_http_server.get_app(secured))
            assert status() == 401
            assert status("stranger") == FeastPermissionError("").http_status_code()
            assert status("reader") == 200
            if engine == "opa":
                assert status("unlucky") == 503
        finally:
            no_security_manager()


def test_stream_table_round_trip():
    table = pa.table(
        {"x": list(range(200_000)), "s": ["v"] * 200_000},
        schema=pa.schema([("x", pa.int64()), ("s", pa.string())], {"k": "v"}),
    )
    chunks = list(TableStream(table))
    assert len(chunks) > 1
    result = pa.ipc.open_stream(b"".join(chunks)).read_all()
    assert result.equals(table, check_metadata=True)

    empty = table.slice(0, 0)
    result = pa.ipc.open_stream(b"".join(TableStream(empty))).read_all()
    assert result.num_rows == 0 and result.schema == table.schema


@pytest.mark.parametrize("keep", [1, 2])
def test_truncated_result_raises(keep):
    """A server that fails half way must not look like a shorter result."""
    app = FastAPI()

    @app.post("/offline/read")
    def read():
        def body():
            sink = ChunkSink()
            table = pa.table({"x": [1, 2, 3]})
            writer = pa.ipc.new_stream(pa.PythonFile(sink, mode="w"), table.schema)
            for _ in range(keep):
                writer.write_table(table)
                yield from sink.drain()
            raise RuntimeError("the server failed half way")

        return StreamingResponse(body())

    with serve_app(app) as port:
        with pytest.raises((urllib3.exceptions.HTTPError, OSError, pa.ArrowInvalid)):
            _client(port).read("read", {})


@pytest.mark.parametrize(
    "api, status, calls", [("read", 503, 3), ("write", 503, 1), ("read", 500, 1)]
)
def test_only_unavailable_reads_are_retried(api, status, calls):
    app = FastAPI()
    received = []

    @app.post("/offline/call")
    def call():
        received.append(1)
        return Response("nope", status_code=status)

    with serve_app(app) as port:
        with pytest.raises(requests.HTTPError, match=f"{status}.*nope"):
            getattr(_client(port, retries=2), api)("call", {})
    assert len(received) == calls


def test_a_retried_request_sends_its_table_again():
    app = FastAPI()
    received = []

    @app.post("/offline/read")
    async def read(request: Request):
        received.append(await request.body())
        if len(received) == 1:
            return Response(status_code=503)
        return StreamingResponse(TableStream(read_request_table(received[-1])[0]))

    table = pa.table({"x": [1, 2, 3]})
    with serve_app(app) as port:
        assert _client(port, retries=2).read("read", {"a": 1}, table).equals(table)
    assert len(received) == 2 and received[0] == received[1]


def test_error_of_a_rejected_upload_is_reported():
    """The server can respond before it has read a large table."""
    app = FastAPI()

    @app.post("/offline/write")
    async def write():
        return Response("denied", status_code=401)

    table = pa.table({"x": pa.array(range(5_000_000))})
    with serve_app(app) as port:
        with pytest.raises(requests.HTTPError, match="401.*denied"):
            _client(port).write("write", {}, table)
