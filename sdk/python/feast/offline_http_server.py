"""
Arrow over HTTP implementation of the offline server.

See ``feast.arrow_http`` for the format of the requests. Results are returned as
Arrow IPC streams.

The endpoints live in a router, so they can be served on their own
(``feast serve_offline --transport http``) or be included in another FastAPI app.
"""

import json
import logging
import traceback
from typing import (
    Annotated,
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Literal,
    NamedTuple,
    Optional,
    Type,
    Union,
)

import pyarrow as pa
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ValidationError

from feast import FeatureStore
from feast.arrow_http import (
    ARROW_STREAM_MEDIA_TYPE,
    ROUTE_PREFIX,
    TableStream,
    read_request_table,
)
from feast.errors import FeastError
from feast.offline_service import OfflineStoreService
from feast.permissions.server.rest import inject_user_details
from feast.permissions.server.utils import (
    ServerType,
    init_auth_manager,
    init_security_manager,
    str_to_auth_manager_type,
)

logger = logging.getLogger(__name__)


class GetHistoricalFeaturesParams(BaseModel):
    feature_view_names: List[str]
    name_aliases: List[Optional[str]]
    feature_refs: List[str]
    project: str
    full_feature_names: bool = False
    join_key_maps: Optional[List[Dict[str, str]]] = None
    entity_df_sql: Optional[str] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None


class PullAllParams(BaseModel):
    data_source_name: str
    join_key_columns: List[str]
    feature_name_columns: List[str]
    timestamp_field: str
    created_timestamp_column: Optional[str] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None


class PullLatestParams(PullAllParams):
    start_date: str
    end_date: str


class OfflineWriteBatchParams(BaseModel):
    feature_view_names: List[str]
    name_aliases: List[Optional[str]]


class WriteLoggedFeaturesParams(BaseModel):
    feature_service_name: str


class PersistParams(BaseModel):
    retrieve_func: Literal[
        "get_historical_features",
        "pull_all_from_table_or_query",
        "pull_latest_from_table_or_query",
    ]
    retrieve_parameters: Union[GetHistoricalFeaturesParams, PullAllParams]
    data_source_name: str
    allow_overwrite: bool = False
    timeout: Optional[int] = None


class DataSourceParams(BaseModel):
    data_source_proto: str


class TableRequest(NamedTuple):
    params: Dict[str, Any]
    table: Optional[pa.Table]


def _table_request(
    model: Type[BaseModel], table_required: bool = False
) -> Callable[[Request], Awaitable[TableRequest]]:
    """Creates the dependency that reads the request of an API that takes a table.

    FastAPI resolves it after the dependencies of the router, so the body of an
    unauthenticated request is not read.
    """

    async def parse(request: Request) -> TableRequest:
        media_type = request.headers.get("content-type", "").split(";")[0].strip()
        table = None
        if media_type == ARROW_STREAM_MEDIA_TYPE:
            body = bytearray()
            async for chunk in request.stream():
                body += chunk
            try:
                table, parameters = await run_in_threadpool(read_request_table, body)
            except pa.ArrowInvalid as e:
                raise HTTPException(422, f"Invalid Arrow stream: {e}")
        elif media_type == "application/json" and not table_required:
            parameters = await request.body()
        else:
            raise HTTPException(
                415, f"Expected a body of type {ARROW_STREAM_MEDIA_TYPE}"
            )
        try:
            return TableRequest(
                model.model_validate_json(parameters).model_dump(), table
            )
        except ValidationError as e:
            raise RequestValidationError(e.errors(include_context=False))

    return parse


def _table_request_docs(
    model: Type[BaseModel], table_required: bool = False
) -> Dict[str, Any]:
    content: Dict[str, Any] = {
        ARROW_STREAM_MEDIA_TYPE: {
            "schema": {
                "type": "string",
                "format": "binary",
                "description": "The table, with the JSON encoded parameters in the "
                "`feast.parameters` key of its schema metadata.",
            }
        }
    }
    if not table_required:
        content["application/json"] = {"schema": model.model_json_schema()}
    return {"requestBody": {"required": True, "content": content}}


def _arrow_response(table: pa.Table) -> StreamingResponse:
    return StreamingResponse(TableStream(table), media_type=ARROW_STREAM_MEDIA_TYPE)


def get_offline_router(store: FeatureStore) -> APIRouter:
    """
    Creates the router with the offline store endpoints.

    The app that includes it must initialize the auth manager for REST, and should
    respond to a FeastError with its ``to_error_detail()``.
    """
    service = OfflineStoreService(store)
    router = APIRouter(
        prefix=ROUTE_PREFIX,
        tags=["Offline store"],
        dependencies=[Depends(inject_user_details)],
    )
    arrow_docs: Dict[str, Any] = {
        "response_class": StreamingResponse,
        "responses": {200: {"content": {ARROW_STREAM_MEDIA_TYPE: {}}}},
    }

    # The endpoints block on the offline store. They are not async, so that FastAPI
    # runs them in its thread pool. Queries finish before the response starts, so
    # their errors still get a proper status code.

    @router.post(
        "/get_historical_features",
        openapi_extra=_table_request_docs(GetHistoricalFeaturesParams),
        **arrow_docs,
    )
    def get_historical_features(
        request: Annotated[
            TableRequest, Depends(_table_request(GetHistoricalFeaturesParams))
        ],
    ):
        return _arrow_response(
            service.read("get_historical_features", request.params, request.table)
        )

    @router.post("/pull_all_from_table_or_query", **arrow_docs)
    def pull_all_from_table_or_query(params: PullAllParams):
        return _arrow_response(
            service.read("pull_all_from_table_or_query", params.model_dump())
        )

    @router.post("/pull_latest_from_table_or_query", **arrow_docs)
    def pull_latest_from_table_or_query(params: PullLatestParams):
        return _arrow_response(
            service.read("pull_latest_from_table_or_query", params.model_dump())
        )

    @router.post("/get_table_column_names_and_types_from_data_source", **arrow_docs)
    def get_table_column_names_and_types_from_data_source(params: DataSourceParams):
        return _arrow_response(
            service.read(
                "get_table_column_names_and_types_from_data_source",
                params.model_dump(),
            )
        )

    @router.post(
        "/offline_write_batch",
        openapi_extra=_table_request_docs(OfflineWriteBatchParams, table_required=True),
        status_code=204,
    )
    def offline_write_batch(
        request: Annotated[
            TableRequest,
            Depends(_table_request(OfflineWriteBatchParams, table_required=True)),
        ],
    ) -> None:
        service.write("offline_write_batch", request.params, request.table)

    @router.post(
        "/write_logged_features",
        openapi_extra=_table_request_docs(
            WriteLoggedFeaturesParams, table_required=True
        ),
        status_code=204,
    )
    def write_logged_features(
        request: Annotated[
            TableRequest,
            Depends(_table_request(WriteLoggedFeaturesParams, table_required=True)),
        ],
    ) -> None:
        service.write("write_logged_features", request.params, request.table)

    @router.post(
        "/persist",
        openapi_extra=_table_request_docs(PersistParams),
        status_code=204,
    )
    def persist(
        request: Annotated[TableRequest, Depends(_table_request(PersistParams))],
    ) -> None:
        service.write("persist", request.params, request.table)

    @router.post("/validate_data_source", status_code=204)
    def validate_data_source(params: DataSourceParams) -> None:
        service.write("validate_data_source", params.model_dump())

    return router


def get_app(store: FeatureStore) -> FastAPI:
    """Creates an app that serves only the offline store endpoints."""
    app = FastAPI(title="Feast offline server")
    app.include_router(get_offline_router(store))

    @app.get("/health")
    def health() -> Dict[str, str]:
        return {"status": "ok"}

    @app.exception_handler(FeastError)
    async def feast_error_handler(request: Request, exc: FeastError) -> JSONResponse:
        logger.error(
            "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
        )
        return JSONResponse(
            status_code=exc.http_status_code(),
            content=json.loads(exc.to_error_detail()),
        )

    @app.exception_handler(Exception)
    async def unexpected_error_handler(
        request: Request, exc: Exception
    ) -> JSONResponse:
        # Starlette raises the exception again, so the server logs it.
        return JSONResponse(status_code=500, content={"detail": str(exc)})

    return app


def init_auth(store: FeatureStore) -> None:
    auth_type = str_to_auth_manager_type(store.config.auth_config.type)
    init_security_manager(auth_type=auth_type, fs=store)
    init_auth_manager(
        auth_type=auth_type,
        server_type=ServerType.REST,
        auth_config=store.config.auth_config,
    )


def start_server(
    store: FeatureStore,
    host: str,
    port: int,
    tls_key_path: str = "",
    tls_cert_path: str = "",
) -> None:
    import uvicorn

    init_auth(store)
    uvicorn.run(
        get_app(store),
        host=host,
        port=port,
        ssl_keyfile=tls_key_path or None,
        ssl_certfile=tls_cert_path or None,
    )
