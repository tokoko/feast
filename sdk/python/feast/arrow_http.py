"""
Wire format shared by the client and the server of the Arrow over HTTP offline store.

A request without a table is a JSON object. A request with a table is an Arrow IPC
stream that carries the same JSON object in its schema metadata, so both can be sent
in one body, without the copies and the parsing that a multipart request needs.
"""

import io
from typing import Any, Iterator, List, Optional, Tuple

import pyarrow as pa

ARROW_STREAM_MEDIA_TYPE = "application/vnd.apache.arrow.stream"
ROUTE_PREFIX = "/offline"

_PARAMETERS_KEY = b"feast.parameters"

# Tables are sliced into batches of at most this many rows, and small buffers are
# joined into chunks of about this many bytes.
_MAX_BATCH_ROWS = 64 * 1024
_CHUNK_BYTES = 1024 * 1024


class ChunkSink(io.RawIOBase):
    """Collects the writes of an IPC stream writer until they are drained."""

    def __init__(self) -> None:
        self._buffers: List[Any] = []
        self._size = 0

    def writable(self) -> bool:
        return True

    def write(self, data: Any) -> int:
        view = memoryview(data)
        self._buffers.append(view)
        self._size += view.nbytes
        return view.nbytes

    def drain(self, min_bytes: int = 1) -> Iterator[bytes]:
        if self._size >= min_bytes:
            buffers, self._buffers, self._size = self._buffers, [], 0
            yield b"".join(buffers)


class TableStream:
    """
    Iterates over a table as chunks of an Arrow IPC stream.

    Each iteration starts from the beginning, so that a request can be sent again.
    """

    def __init__(self, table: pa.Table, parameters: Optional[str] = None):
        if parameters is not None:
            metadata = dict(table.schema.metadata or {})
            metadata[_PARAMETERS_KEY] = parameters.encode()
            table = table.replace_schema_metadata(metadata)
        self._table = table

    def __iter__(self) -> Iterator[bytes]:
        sink = ChunkSink()
        schema = self._table.schema
        with pa.ipc.new_stream(pa.PythonFile(sink, mode="w"), schema) as writer:
            for batch in self._table.to_batches(max_chunksize=_MAX_BATCH_ROWS):
                writer.write_batch(batch)
                yield from sink.drain(_CHUNK_BYTES)
        yield from sink.drain()


def read_request_table(body: Any) -> Tuple[pa.Table, bytes]:
    """Reads the table and the JSON parameters of a request."""
    with pa.ipc.open_stream(pa.py_buffer(body)) as reader:
        table = reader.read_all()
    metadata = dict(table.schema.metadata or {})
    # Removed from the table, as offline stores can write the metadata to files.
    parameters = metadata.pop(_PARAMETERS_KEY, b"{}")
    return table.replace_schema_metadata(metadata or None), parameters
