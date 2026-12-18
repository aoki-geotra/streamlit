# Copyright (c) Streamlit Inc. (2018-2022) Snowflake Inc. (2022-2026)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# ruff: noqa: RUF029  # Async route handlers are idiomatic even without await

"""HTTP long-polling transport for the Starlette server.

This is a fallback for environments where WebSocket connections are blocked
(e.g. by proxies or firewalls). It exposes the same ForwardMsg/BackMsg stream
as the WebSocket endpoint over plain HTTP requests:

- ``POST _stcore/stream/http/connect``: Create a session connection.
- ``GET _stcore/stream/http/poll``: Long-poll for ForwardMsgs.
- ``POST _stcore/stream/http/send``: Send a single BackMsg.
- ``POST _stcore/stream/http/disconnect``: Close the connection.

Poll responses contain zero or more frames, each encoded as a 4-byte big-endian
length prefix followed by a serialized ForwardMsg. Messages are kept on the
server until the client acknowledges them via the ``ack`` query parameter of the
next poll, so a failed poll request can be retried without losing messages.
"""

from __future__ import annotations

import asyncio
import secrets
import struct
from collections import deque
from typing import TYPE_CHECKING, Any, Final, Literal

from streamlit import config
from streamlit.auth_util import get_expose_tokens_config
from streamlit.logger import get_logger
from streamlit.runtime.runtime_util import serialize_forward_msg
from streamlit.runtime.session_manager import (
    ClientContext,
    SessionClient,
    SessionClientDisconnectedError,
)
from streamlit.web.server.starlette import starlette_websocket
from streamlit.web.server.starlette.starlette_server_config import (
    WEBSOCKET_MAX_SEND_QUEUE_SIZE,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

    from starlette.requests import Request
    from starlette.responses import Response
    from starlette.routing import BaseRoute

    from streamlit.proto.ForwardMsg_pb2 import ForwardMsg
    from streamlit.runtime import Runtime

_LOGGER: Final = get_logger(__name__)

StreamTransport = Literal["auto", "websocket", "http"]
_VALID_STREAM_TRANSPORTS: Final[tuple[StreamTransport, ...]] = (
    "auto",
    "websocket",
    "http",
)

_ROUTE_HTTP_STREAM: Final = "_stcore/stream/http"

# How long a poll request is held open while waiting for messages.
HTTP_POLL_TIMEOUT_SECONDS: Final = 25.0

# If no poll request is active for this long, the connection is considered
# dead and the session is disconnected (it can still be reconnected within the
# regular disconnected-session window).
HTTP_CONNECTION_IDLE_TIMEOUT_SECONDS: Final = 45.0

_FRAME_HEADER: Final = struct.Struct(">I")

HEADER_FIRST_SEQ: Final = "X-Streamlit-First-Seq"
HEADER_SESSION_ID: Final = "X-Streamlit-Session-Id"
HEADER_XSRF_TOKEN: Final = "X-Xsrftoken"  # noqa: S105 - header name, not a secret


def get_stream_transport() -> StreamTransport:
    """Return the configured stream transport, falling back to "auto"."""
    value = config.get_option("server.streamTransport")
    if value in _VALID_STREAM_TRANSPORTS:
        return value  # type: ignore[no-any-return]
    _LOGGER.warning(
        "Invalid value for server.streamTransport: %r. Expected one of %s. "
        'Falling back to "auto".',
        value,
        ", ".join(_VALID_STREAM_TRANSPORTS),
    )
    return "auto"


def encode_frames(payloads: Iterable[bytes]) -> bytes:
    """Encode payloads as length-prefixed frames."""
    return b"".join(_FRAME_HEADER.pack(len(p)) + p for p in payloads)


class HttpClientContext(ClientContext):
    """ClientContext captured from the HTTP connect request."""

    def __init__(self, request: Request) -> None:
        self._headers: list[tuple[str, str]] = list(request.headers.items())
        self._cookies: dict[str, str] = dict(request.cookies)
        client = request.client
        self._remote_ip: str | None = client.host if client else None

    @property
    def headers(self) -> Iterable[tuple[str, str]]:
        """All headers as (name, value) tuples."""
        return self._headers

    @property
    def cookies(self) -> Mapping[str, str]:
        """Cookies as a name-to-value mapping."""
        return self._cookies

    @property
    def remote_ip(self) -> str | None:
        """The client's remote IP address."""
        return self._remote_ip


class HttpSessionClient(SessionClient):
    """SessionClient that buffers ForwardMsgs until they are fetched by a poll.

    Every message gets a monotonically increasing sequence number (starting at
    1). Messages stay buffered until they are acknowledged, which allows the
    client to safely retry a poll that failed in transit.

    Threading: All methods must be called on the event loop thread.

    Parameters
    ----------
    client_context
        The context of the HTTP request that created this connection.
    on_idle
        Called when no poll was active for ``idle_timeout`` seconds.
    idle_timeout
        Seconds of inactivity before ``on_idle`` is called.
    """

    def __init__(
        self,
        client_context: ClientContext,
        *,
        on_idle: Callable[[], None],
        idle_timeout: float = HTTP_CONNECTION_IDLE_TIMEOUT_SECONDS,
    ) -> None:
        self._client_context = client_context
        self._on_idle = on_idle
        self._idle_timeout = idle_timeout
        self._buffer: deque[tuple[int, bytes]] = deque()
        self._next_seq = 1
        self._closed = False
        self._new_data = asyncio.Event()
        self._active_poll_id = 0
        self._idle_handle: asyncio.TimerHandle | None = None
        self._schedule_idle_timer()

    @property
    def client_context(self) -> ClientContext:
        """Return the client's connection context."""
        return self._client_context

    @property
    def is_closed(self) -> bool:
        """Whether this client has been closed."""
        return self._closed

    def write_forward_msg(self, msg: ForwardMsg) -> None:
        """Buffer a ForwardMsg until the browser polls for it.

        Raises
        ------
        SessionClientDisconnectedError
            If the client is closed or too many messages are unacknowledged
            (the browser is not polling fast enough).
        """
        if self._closed:
            raise SessionClientDisconnectedError

        if len(self._buffer) >= WEBSOCKET_MAX_SEND_QUEUE_SIZE:
            self.close()
            raise SessionClientDisconnectedError

        self._buffer.append((self._next_seq, serialize_forward_msg(msg)))
        self._next_seq += 1
        self._new_data.set()

    def ack(self, seq: int) -> None:
        """Drop all buffered messages with a sequence number <= seq."""
        while self._buffer and self._buffer[0][0] <= seq:
            self._buffer.popleft()

    async def poll(
        self, *, ack: int, timeout: float | None = None
    ) -> tuple[int, list[bytes]]:
        """Wait for unacknowledged messages.

        Only one poll can be active at a time: starting a new poll makes any
        older poll return immediately with no messages.

        Returns
        -------
        tuple[int, list[bytes]]
            The sequence number of the first returned message, and the
            serialized messages. The list is empty if the poll timed out or was
            superseded.

        Raises
        ------
        SessionClientDisconnectedError
            If the client is (or gets) closed.
        """
        if self._closed:
            raise SessionClientDisconnectedError

        if timeout is None:
            timeout = HTTP_POLL_TIMEOUT_SECONDS

        self.ack(ack)
        self._cancel_idle_timer()

        self._active_poll_id += 1
        poll_id = self._active_poll_id
        # Wake up a superseded poll so that it returns right away.
        self._new_data.set()
        self._new_data = asyncio.Event()

        try:
            if not self._buffer:
                try:
                    await asyncio.wait_for(self._new_data.wait(), timeout=timeout)
                except asyncio.TimeoutError:
                    pass

            if self._closed:
                raise SessionClientDisconnectedError

            if poll_id != self._active_poll_id or not self._buffer:
                return 0, []

            return self._buffer[0][0], [payload for _, payload in self._buffer]
        finally:
            if poll_id == self._active_poll_id and not self._closed:
                self._schedule_idle_timer()

    def close(self) -> None:
        """Close the client and wake up any pending poll."""
        if self._closed:
            return
        self._closed = True
        self._buffer.clear()
        self._cancel_idle_timer()
        self._new_data.set()

    def _schedule_idle_timer(self) -> None:
        self._cancel_idle_timer()
        loop = asyncio.get_running_loop()
        self._idle_handle = loop.call_later(self._idle_timeout, self._on_idle)

    def _cancel_idle_timer(self) -> None:
        if self._idle_handle is not None:
            self._idle_handle.cancel()
            self._idle_handle = None


class _HttpConnectionRegistry:
    """Track active HTTP stream connections and their sessions."""

    def __init__(self, runtime: Runtime) -> None:
        self._runtime = runtime
        self._clients: dict[str, tuple[HttpSessionClient, str]] = {}
        self._connection_by_session: dict[str, str] = {}

    def get(self, connection_id: str | None) -> tuple[HttpSessionClient, str] | None:
        if not connection_id:
            return None
        return self._clients.get(connection_id)

    def connect(
        self,
        *,
        client_context: ClientContext,
        user_info: dict[str, Any],
        existing_session_id: str | None,
    ) -> str:
        """Create a new connection and return its connection ID."""
        # A reconnecting browser may still have a stale connection for the same
        # session. Close it first so that its idle timer cannot disconnect the
        # reconnected session later.
        if existing_session_id in self._connection_by_session:
            self.close(self._connection_by_session[existing_session_id])

        connection_id = secrets.token_urlsafe(32)
        client = HttpSessionClient(
            client_context,
            on_idle=lambda: self.close(connection_id),
            idle_timeout=HTTP_CONNECTION_IDLE_TIMEOUT_SECONDS,
        )
        try:
            session_id = self._runtime.connect_session(
                client=client,
                user_info=user_info,
                existing_session_id=existing_session_id,
            )
        except BaseException:
            client.close()
            raise

        self._clients[connection_id] = (client, session_id)
        self._connection_by_session[session_id] = connection_id
        return connection_id

    def close(self, connection_id: str) -> None:
        """Close a connection and disconnect its session (no-op if unknown)."""
        entry = self._clients.pop(connection_id, None)
        if entry is None:
            return
        client, session_id = entry
        if self._connection_by_session.get(session_id) == connection_id:
            del self._connection_by_session[session_id]
        client.close()
        self._runtime.disconnect_session(session_id)


def create_http_stream_routes(
    runtime: Runtime, base_url: str | None
) -> list[BaseRoute]:
    """Create the HTTP long-polling stream routes.

    Parameters
    ----------
    runtime
        The Streamlit runtime instance that manages sessions and script execution.
    base_url
        Optional base URL path prefix for the routes.

    Returns
    -------
    list[BaseRoute]
        The connect, poll, send and disconnect routes (plus CORS preflight).
    """
    from starlette.responses import JSONResponse, Response
    from starlette.routing import Route

    from streamlit.url_util import make_url_path

    registry = _HttpConnectionRegistry(runtime)
    expose_tokens = get_expose_tokens_config()

    def _path(name: str) -> str:
        return make_url_path(base_url or "", f"{_ROUTE_HTTP_STREAM}/{name}")

    def _is_origin_allowed(request: Request) -> bool:
        return starlette_websocket._is_origin_allowed(
            request.headers.get("Origin"), request.headers.get("Host")
        )

    def _finalize(request: Request, response: Response) -> Response:
        response.headers["Cache-Control"] = "no-store"
        origin = request.headers.get("Origin")
        if origin:
            # The origin was already validated by _is_origin_allowed.
            response.headers["Access-Control-Allow-Origin"] = origin
            response.headers["Access-Control-Allow-Credentials"] = "true"
            response.headers["Access-Control-Expose-Headers"] = HEADER_FIRST_SEQ
            response.headers["Vary"] = "Origin"
        return response

    def _reject_origin(request: Request) -> Response:
        _LOGGER.warning(
            "Rejecting HTTP stream request from disallowed origin: %s",
            request.headers.get("Origin"),
        )
        return Response(status_code=403)

    def _gone(request: Request) -> Response:
        return _finalize(request, Response(status_code=410))

    async def _options(request: Request) -> Response:
        if not _is_origin_allowed(request):
            return _reject_origin(request)
        response = Response(status_code=204)
        response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
        response.headers["Access-Control-Allow-Headers"] = (
            f"Content-Type, {HEADER_XSRF_TOKEN}, {HEADER_SESSION_ID}"
        )
        return _finalize(request, response)

    async def _connect(request: Request) -> Response:
        if not _is_origin_allowed(request):
            return _reject_origin(request)

        user_info = starlette_websocket.build_user_info(
            headers=request.headers,
            cookies=request.cookies,
            xsrf_token=request.headers.get(HEADER_XSRF_TOKEN),
            expose_tokens=expose_tokens,
        )
        connection_id = registry.connect(
            client_context=HttpClientContext(request),
            user_info=user_info,
            existing_session_id=request.headers.get(HEADER_SESSION_ID) or None,
        )
        return _finalize(request, JSONResponse({"connectionId": connection_id}))

    async def _poll(request: Request) -> Response:
        if not _is_origin_allowed(request):
            return _reject_origin(request)

        entry = registry.get(request.query_params.get("connectionId"))
        if entry is None:
            return _gone(request)
        client, _ = entry

        try:
            ack = int(request.query_params.get("ack", "0"))
        except ValueError:
            return _finalize(request, Response(status_code=400))

        try:
            first_seq, payloads = await client.poll(ack=ack)
        except SessionClientDisconnectedError:
            return _gone(request)

        if not payloads:
            return _finalize(request, Response(status_code=204))

        response = Response(
            content=encode_frames(payloads),
            media_type="application/octet-stream",
        )
        response.headers[HEADER_FIRST_SEQ] = str(first_seq)
        return _finalize(request, response)

    async def _send(request: Request) -> Response:
        if not _is_origin_allowed(request):
            return _reject_origin(request)

        connection_id = request.query_params.get("connectionId")
        entry = registry.get(connection_id)
        if entry is None or connection_id is None:
            return _gone(request)
        _, session_id = entry

        data = await request.body()
        result = starlette_websocket.dispatch_backmsg(runtime, session_id, data)
        if result != starlette_websocket.BackMsgDispatchResult.CONTINUE:
            registry.close(connection_id)
        return _finalize(request, Response(status_code=204))

    async def _disconnect(request: Request) -> Response:
        if not _is_origin_allowed(request):
            return _reject_origin(request)

        connection_id = request.query_params.get("connectionId")
        if connection_id:
            registry.close(connection_id)
        return _finalize(request, Response(status_code=204))

    return [
        Route(_path("connect"), _connect, methods=["POST"]),
        Route(_path("poll"), _poll, methods=["GET"]),
        Route(_path("send"), _send, methods=["POST"]),
        Route(_path("disconnect"), _disconnect, methods=["POST"]),
        Route(_path("{name}"), _options, methods=["OPTIONS"]),
    ]
