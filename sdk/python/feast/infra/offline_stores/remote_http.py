"""Arrow over HTTP client of the remote offline store."""

import json
from typing import Any, Dict, Optional, Union

import pyarrow as pa
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from feast.arrow_http import ARROW_STREAM_MEDIA_TYPE, ROUTE_PREFIX, TableStream
from feast.errors import FeastError
from feast.permissions.auth.auth_type import AuthType
from feast.permissions.auth_model import AuthConfig
from feast.permissions.client.client_auth_token import get_auth_token


class OfflineHttpClient:
    """
    Calls the endpoints of ``feast.offline_http_server``.

    It does not use the session that the remote online store shares, because that
    one also sends POST requests again after a 5xx response. This would append the
    rows of an offline write twice, and run a failing query several times.
    """

    def __init__(
        self,
        scheme: str,
        host: str,
        port: Optional[int],
        auth_config: AuthConfig,
        cert: str = "",
        connection_retries: int = 3,
    ):
        netloc = f"{host}:{port}" if port is not None else host
        self._base_url = f"{scheme}://{netloc}"
        self._auth_config = auth_config
        self._verify: Union[bool, str] = cert or True
        self._connection_retries = connection_retries

    def read(
        self, api: str, parameters: Dict[str, Any], table: Optional[pa.Table] = None
    ) -> pa.Table:
        with (
            self._session(idempotent=True) as session,
            self._post(session, api, parameters, table) as response,
        ):
            # A server that fails half way closes the connection without the last
            # chunk, which makes the read below raise.
            with pa.ipc.open_stream(pa.PythonFile(response.raw, mode="r")) as reader:
                return reader.read_all()

    def write(
        self, api: str, parameters: Dict[str, Any], table: Optional[pa.Table] = None
    ) -> None:
        with (
            self._session(idempotent=False) as session,
            self._post(session, api, parameters, table),
        ):
            pass

    def _session(self, idempotent: bool) -> requests.Session:
        session = requests.Session()
        # A failed connection is always safe to retry. A 503 is only retried for
        # reads, as a proxy can also return it after the server got the request.
        retry = Retry(
            total=self._connection_retries,
            connect=self._connection_retries,
            read=False,
            other=0,
            redirect=0,
            status_forcelist=[503],
            allowed_methods=["POST"] if idempotent else ["GET"],
            backoff_factor=0.5,
            raise_on_status=False,
        )
        session.mount(self._base_url, HTTPAdapter(max_retries=retry))
        if self._auth_config.type != AuthType.NONE.value:
            token = get_auth_token(self._auth_config)
            session.headers["Authorization"] = f"Bearer {token}"
        return session

    def _post(
        self,
        session: requests.Session,
        api: str,
        parameters: Dict[str, Any],
        table: Optional[pa.Table],
    ) -> requests.Response:
        encoded = json.dumps(parameters)
        response = session.post(
            f"{self._base_url}{ROUTE_PREFIX}/{api}",
            data=encoded if table is None else TableStream(table, encoded),
            headers={
                "Content-Type": "application/json"
                if table is None
                else ARROW_STREAM_MEDIA_TYPE,
                # The result is read from the raw response, which is not decompressed.
                "Accept-Encoding": "identity",
            },
            stream=True,
            verify=self._verify,
            allow_redirects=False,
        )
        if response.status_code not in (200, 204):
            with response:
                raise _to_exception(response)
        return response


def _to_exception(response: requests.Response) -> Exception:
    try:
        detail = response.json()
    except ValueError:
        detail = response.text
    # The feature server sends the error detail as a JSON encoded string.
    encoded = detail if isinstance(detail, str) else json.dumps(detail)
    if '"class"' in encoded:
        error = FeastError.from_error_detail(encoded)
        if error is not None:
            return error
    return requests.HTTPError(
        f"Offline server returned {response.status_code} for {response.url}: {encoded}",
        response=response,
    )
