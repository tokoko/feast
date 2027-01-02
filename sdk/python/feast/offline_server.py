import ast
import json
import logging
import os
import signal
import sys
import threading
import traceback
from typing import Any, Dict, Iterator, List, Optional, Union

_FIPS_CIPHER_SUITES = ":".join(
    [
        "ECDHE-RSA-AES128-GCM-SHA256",
        "ECDHE-RSA-AES256-GCM-SHA384",
        "ECDHE-ECDSA-AES128-GCM-SHA256",
        "ECDHE-ECDSA-AES256-GCM-SHA384",
        "AES128-GCM-SHA256",
        "AES256-GCM-SHA384",
    ]
)


def _is_fips_enabled() -> bool:
    try:
        with open("/proc/sys/crypto/fips_enabled") as f:
            return f.read().strip() == "1"
    except (FileNotFoundError, PermissionError, OSError):
        return False


def _configure_grpc_fips() -> bool:
    if _is_fips_enabled() and "GRPC_SSL_CIPHER_SUITES" not in os.environ:
        os.environ["GRPC_SSL_CIPHER_SUITES"] = _FIPS_CIPHER_SUITES
        return True
    return False


# On FIPS-enabled systems (notably IBM Power ppc64le), gRPC reads
# GRPC_SSL_CIPHER_SUITES during shared-library initialization.  The env var
# must be set before any gRPC-linked module (pyarrow.flight) is imported.
_fips_configured = _configure_grpc_fips()

import click  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.flight as fl  # noqa: E402

from feast import FeatureStore  # noqa: E402
from feast.arrow_error_handler import (  # noqa: E402
    arrow_server_error_handling_decorator,
)
from feast.offline_service import OfflineStoreService  # noqa: E402
from feast.permissions.server.arrow import (  # noqa: E402
    AuthorizationMiddlewareFactory,
    inject_user_details_decorator,
)
from feast.permissions.server.utils import (  # noqa: E402
    AuthManagerType,
    ServerType,
    init_auth_manager,
    init_security_manager,
    str_to_auth_manager_type,
)

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

if _fips_configured:
    logger.info("FIPS mode detected, configured FIPS-compliant gRPC cipher suites.")


# Arrow Flight/IPC refuses to send any single RecordBatch above 2GiB
# ("Cannot send record batches exceeding 2GiB yet"); stay well under it.
_MAX_BATCH_BYTES = 1_500_000_000


def _split_oversized(batch: pa.RecordBatch) -> Iterator[pa.RecordBatch]:
    if batch.num_rows <= 1 or pa.ipc.get_record_batch_size(batch) <= _MAX_BATCH_BYTES:
        yield batch
        return
    half = batch.num_rows // 2
    yield from _split_oversized(batch.slice(0, half))
    yield from _split_oversized(batch.slice(half))


def _bounded_reader(
    data: Union[pa.Table, pa.RecordBatchReader],
) -> pa.RecordBatchReader:
    """Re-batch a result so no single RecordBatch exceeds _MAX_BATCH_BYTES."""
    batches = data.to_batches() if isinstance(data, pa.Table) else data
    return pa.RecordBatchReader.from_batches(
        data.schema, (part for batch in batches for part in _split_oversized(batch))
    )


def _entity_table(data: pa.Table) -> Optional[pa.Table]:
    """Returns None for the placeholder that clients send when they have no table."""
    return None if data.column_names == ["key"] else data


class OfflineServer(fl.FlightServerBase):
    def __init__(
        self,
        store: FeatureStore,
        location: str,
        host: str = "localhost",
        tls_certificates: List = [],
        **kwargs,
    ):
        super(OfflineServer, self).__init__(
            location=location,
            middleware=self.arrow_flight_auth_middleware(
                str_to_auth_manager_type(store.config.auth_config.type)
            ),
            tls_certificates=tls_certificates,
            verify_client=False,  # this is needed for when we don't need mTLS
            **kwargs,
        )
        self._location = location
        # A dictionary of configured flights, e.g. API calls received and not yet served
        self.flights: Dict[str, Any] = {}
        self.store = store
        self.service = OfflineStoreService(store)
        self.host = host
        self.tls_certificates = tls_certificates

    def arrow_flight_auth_middleware(
        self,
        auth_type: AuthManagerType,
    ) -> dict[str, fl.ServerMiddlewareFactory]:
        """
        A dictionary with the configured middlewares to support extracting the user details when the authorization manager is defined.
        The authorization middleware key is `auth`.

        Returns:
            dict[str, fl.ServerMiddlewareFactory]: Optional dictionary of middlewares. If the authorization type is set to `NONE`, it returns an empty dict.
        """

        if auth_type == AuthManagerType.NONE:
            return {}

        return {
            "auth": AuthorizationMiddlewareFactory(),
        }

    @classmethod
    def descriptor_to_key(self, descriptor: fl.FlightDescriptor):
        return (
            descriptor.descriptor_type.value,
            descriptor.command,
            tuple(descriptor.path or tuple()),
        )

    def _make_flight_info(self, key: Any, descriptor: fl.FlightDescriptor):
        if len(self.tls_certificates) != 0:
            location = fl.Location.for_grpc_tls(self.host, self.port)
        else:
            location = fl.Location.for_grpc_tcp(self.host, self.port)
        endpoints = [
            fl.FlightEndpoint(repr(key), [location]),
        ]
        schema = pa.schema([])

        return fl.FlightInfo(schema, descriptor, endpoints, -1, -1)

    @inject_user_details_decorator
    @arrow_server_error_handling_decorator
    def list_flights(self, context: fl.ServerCallContext, criteria: bytes):
        for key, table in self.flights.items():
            if key[1] is not None:
                descriptor = fl.FlightDescriptor.for_command(key[1])
            else:
                descriptor = fl.FlightDescriptor.for_path(*key[2])

            yield self._make_flight_info(key, descriptor)

    @inject_user_details_decorator
    @arrow_server_error_handling_decorator
    def get_flight_info(
        self, context: fl.ServerCallContext, descriptor: fl.FlightDescriptor
    ):
        key = OfflineServer.descriptor_to_key(descriptor)
        if key in self.flights:
            return self._make_flight_info(key, descriptor)
        raise KeyError("Flight not found.")

    # Expects to receive request parameters and stores them in the flights dictionary
    # Indexed by the unique command
    @inject_user_details_decorator
    @arrow_server_error_handling_decorator
    def do_put(
        self,
        context: fl.ServerCallContext,
        descriptor: fl.FlightDescriptor,
        reader: fl.MetadataRecordBatchReader,
        writer: fl.FlightMetadataWriter,
    ):
        key = OfflineServer.descriptor_to_key(descriptor)
        command = json.loads(key[1])
        if "api" in command:
            data = reader.read_all()
            logger.debug(f"do_put: command is{command}, data is {data}")
            self.flights[key] = data

            self._call_api(command["api"], command, key)
        else:
            logger.warning(f"No 'api' field in command: {command}")

    def _call_api(self, api: str, command: dict, key: Any):
        assert api is not None, "api can not be empty"

        # The data of a read API stays in flights until do_get consumes it.
        if not self.service.is_write_api(api):
            return
        data = self.flights.pop(key)
        try:
            self.service.write(
                api, command, _entity_table(data) if api == "persist" else data
            )
        except Exception as e:
            logger.exception(e)
            traceback.print_exc()
            raise e

    def _validate_do_get_parameters(self, command: dict):
        assert "api" in command, "api parameter is mandatory"

    # Extracts the API parameters from the flights dictionary, delegates the execution to the FeatureStore instance
    # and returns the stream of data
    @inject_user_details_decorator
    @arrow_server_error_handling_decorator
    def do_get(self, context: fl.ServerCallContext, ticket: fl.Ticket):
        key = ast.literal_eval(ticket.ticket.decode())
        if key not in self.flights:
            logger.error(f"Unknown key {key}")
            return None

        command = json.loads(key[1])

        self._validate_do_get_parameters(command)

        api = command["api"]
        logger.debug(f"get command is {command}")
        logger.debug(f"requested api is {api}")
        try:
            table = self.service.read(api, command, _entity_table(self.flights[key]))
        except Exception as e:
            logger.exception(e)
            traceback.print_exc()
            raise e

        # Get service is consumed, so we clear the corresponding flight and data
        del self.flights[key]
        return fl.RecordBatchStream(_bounded_reader(table))

    @inject_user_details_decorator
    @arrow_server_error_handling_decorator
    def do_exchange(
        self,
        context: fl.ServerCallContext,
        descriptor: fl.FlightDescriptor,
        reader: fl.MetadataRecordBatchReader,
        writer: fl.MetadataRecordBatchWriter,
    ):
        """Handle read APIs in a single bidirectional stream.

        Unlike the legacy do_put → get_flight_info → do_get flow (which stores
        intermediate state in ``self.flights`` between calls), ``do_exchange``
        receives the entity data **and** returns the query results within one
        gRPC stream.  This makes the offline server compatible with multiple
        replicas / HPA because no cross-call in-memory state is required.
        """
        key = OfflineServer.descriptor_to_key(descriptor)
        command = json.loads(key[1])
        self._validate_do_get_parameters(command)
        api = command["api"]

        logger.debug(f"do_exchange: api={api}, command={command}")

        # Read the entity data sent by the client on this stream.
        data = reader.read_all()

        try:
            table = self.service.read(api, command, _entity_table(data))
        except Exception as e:
            logger.exception(e)
            traceback.print_exc()
            raise e

        bounded = _bounded_reader(table)
        writer.begin(bounded.schema)
        for batch in bounded:
            writer.write_batch(batch)

    @arrow_server_error_handling_decorator
    def list_actions(self, context):
        return [
            (
                "offline_write_batch",
                "Writes the specified arrow table to the data source underlying the specified feature view.",
            ),
            (
                "write_logged_features",
                "Writes logged features to a specified destination in the offline store.",
            ),
            (
                "persist",
                "Synchronously executes the underlying query and persists the result in the same offline store at the "
                "specified destination.",
            ),
        ]

    def serve(self):
        message = "offline server starting with pid: "
        logger.info(
            message + "[%d]",
            os.getpid(),
            extra={"color_message": message + "[" + click.style("%d", fg="cyan") + "]"},
        )
        super().serve()

    def shutdown(self):
        message = "Sending a shutdown signal to the offline server running with pid:: "
        logger.info(
            message + "[%d]",
            os.getpid(),
            extra={"color_message": message + "[" + click.style("%d", fg="cyan") + "]"},
        )
        super().shutdown()


def _init_auth_manager(store: FeatureStore):
    auth_type = str_to_auth_manager_type(store.config.auth_config.type)
    init_security_manager(auth_type=auth_type, fs=store)
    init_auth_manager(
        auth_type=auth_type,
        server_type=ServerType.ARROW,
        auth_config=store.config.auth_config,
    )


def start_server(
    store: FeatureStore,
    host: str,
    port: int,
    tls_key_path: str = "",
    tls_cert_path: str = "",
):
    _init_auth_manager(store)
    _configure_grpc_fips()

    tls_certificates = []
    scheme = "grpc+tcp"
    if tls_key_path and tls_cert_path:
        logger.info(
            "Found SSL certificates in the args so going to start offline server in TLS(SSL) mode."
        )
        scheme = "grpc+tls"
        with open(tls_cert_path, "rb") as cert_file:
            tls_cert_chain = cert_file.read()
        with open(tls_key_path, "rb") as key_file:
            tls_private_key = key_file.read()
        tls_certificates.append((tls_cert_chain, tls_private_key))

    location = "{}://{}:{}".format(scheme, host, port)
    server = OfflineServer(
        store,
        location=location,
        host=host,
        tls_certificates=tls_certificates,
    )
    _exit_on_sigterm()
    try:
        logger.info(f"Offline store server serving at: {location}")
        server.serve()
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt received, stopping the offline server.")
    finally:
        server.shutdown()
        logger.info("offline server stopped.")
        sys.exit(0)


def _exit_on_sigterm() -> None:
    if threading.current_thread() is not threading.main_thread():
        return

    def _handle_sigterm(signum, frame):
        logger.info("SIGTERM received, stopping the offline server.")
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _handle_sigterm)
