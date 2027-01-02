import contextlib
import threading
import time
from typing import Any, Iterator

import uvicorn

from feast import FeatureStore, offline_http_server
from feast.offline_server import OfflineServer, _init_auth_manager


@contextlib.contextmanager
def serve_app(app: Any) -> Iterator[int]:
    """Serves an ASGI app on a real socket and yields its port."""
    server = uvicorn.Server(
        uvicorn.Config(app, host="localhost", port=0, log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 30
    while not server.started:
        assert thread.is_alive() and time.monotonic() < deadline, "server did not start"
        time.sleep(0.01)
    try:
        yield server.servers[0].sockets[0].getsockname()[1]
    finally:
        server.should_exit = True
        thread.join(timeout=10)


@contextlib.contextmanager
def serve_offline(store: FeatureStore, transport: str) -> Iterator[int]:
    """Runs the offline server of a transport in this process and yields its port."""
    if transport == "http":
        offline_http_server.init_auth(store)
        with serve_app(offline_http_server.get_app(store)) as port:
            yield port
        return
    _init_auth_manager(store=store)
    server = OfflineServer(store=store, location="grpc+tcp://localhost:0")
    try:
        yield server.port
    finally:
        server.shutdown()
