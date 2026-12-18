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

"""Tests for the HTTP long-polling stream transport."""

from __future__ import annotations

import asyncio
import struct
import time
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock

import pytest
from starlette.applications import Starlette
from starlette.testclient import TestClient

from streamlit.proto.BackMsg_pb2 import BackMsg
from streamlit.proto.ForwardMsg_pb2 import ForwardMsg
from streamlit.runtime.session_manager import SessionClientDisconnectedError
from streamlit.web.server.starlette import starlette_http_stream
from streamlit.web.server.starlette.starlette_http_stream import (
    HttpSessionClient,
    create_http_stream_routes,
    encode_frames,
    get_stream_transport,
)
from tests.testutil import patch_config_options

if TYPE_CHECKING:
    from collections.abc import Iterator

    import httpx

_BASE = "/_stcore/stream/http"


def _forward_msg(script_run_count: int = 0) -> ForwardMsg:
    msg = ForwardMsg()
    msg.script_finished = ForwardMsg.FINISHED_SUCCESSFULLY
    msg.metadata.delta_path.append(script_run_count)
    return msg


def _decode_frames(body: bytes) -> list[ForwardMsg]:
    messages: list[ForwardMsg] = []
    offset = 0
    while offset < len(body):
        (length,) = struct.unpack_from(">I", body, offset)
        offset += 4
        msg = ForwardMsg()
        msg.ParseFromString(body[offset : offset + length])
        messages.append(msg)
        offset += length
    return messages


class _FakeRuntime:
    """Minimal runtime that echoes a ForwardMsg on connect and on each BackMsg."""

    def __init__(self) -> None:
        self.clients: dict[str, Any] = {}
        self.connect_calls: list[tuple[str, dict[str, Any], str | None]] = []
        self.backmsgs: list[BackMsg] = []
        self.disconnected: list[str] = []
        self.stopped = False

    def connect_session(
        self,
        client: Any,
        user_info: dict[str, Any],
        existing_session_id: str | None = None,
        session_id_override: str | None = None,
    ) -> str:
        session_id = existing_session_id or f"session-{len(self.connect_calls)}"
        self.connect_calls.append((session_id, dict(user_info), existing_session_id))
        self.clients[session_id] = client
        client.write_forward_msg(_forward_msg())
        return session_id

    def handle_backmsg(self, session_id: str, msg: BackMsg) -> None:
        self.backmsgs.append(msg)
        self.clients[session_id].write_forward_msg(_forward_msg(len(self.backmsgs)))

    def handle_backmsg_deserialization_exception(
        self, session_id: str, exc: BaseException
    ) -> None:  # pragma: no cover - not exercised
        pass

    def disconnect_session(self, session_id: str) -> None:
        self.disconnected.append(session_id)

    def stop(self) -> None:  # pragma: no cover - not exercised
        self.stopped = True


@pytest.fixture
def fake_runtime() -> _FakeRuntime:
    return _FakeRuntime()


@pytest.fixture
def client(
    fake_runtime: _FakeRuntime, monkeypatch: pytest.MonkeyPatch
) -> Iterator[TestClient]:
    monkeypatch.setattr(starlette_http_stream, "HTTP_POLL_TIMEOUT_SECONDS", 0.05)
    app = Starlette(routes=create_http_stream_routes(fake_runtime, None))  # type: ignore[arg-type]
    with TestClient(app) as test_client:
        yield test_client


def _connect(client: TestClient, **headers: str) -> str:
    response = client.post(f"{_BASE}/connect", headers=headers)
    assert response.status_code == 200
    connection_id = response.json()["connectionId"]
    assert isinstance(connection_id, str)
    return connection_id


def _poll(client: TestClient, connection_id: str, ack: int = 0) -> httpx.Response:
    return client.get(
        f"{_BASE}/poll", params={"connectionId": connection_id, "ack": ack}
    )


def test_connect_and_poll_delivers_messages(
    client: TestClient, fake_runtime: _FakeRuntime
) -> None:
    """A poll returns the messages written on connect as length-prefixed frames."""
    connection_id = _connect(client)

    response = _poll(client, connection_id)

    assert response.status_code == 200
    assert response.headers["X-Streamlit-First-Seq"] == "1"
    assert response.headers["Cache-Control"] == "no-store"
    messages = _decode_frames(response.content)
    assert len(messages) == 1
    assert messages[0].WhichOneof("type") == "script_finished"
    # The connection ID is a separate secret, not the session ID.
    assert connection_id not in fake_runtime.clients


def test_unacked_messages_are_redelivered_and_acked_ones_are_not(
    client: TestClient,
) -> None:
    """Messages stay buffered until acknowledged by the next poll."""
    connection_id = _connect(client)

    first = _poll(client, connection_id, ack=0)
    retry = _poll(client, connection_id, ack=0)
    after_ack = _poll(client, connection_id, ack=1)

    assert first.content == retry.content
    assert retry.headers["X-Streamlit-First-Seq"] == "1"
    assert after_ack.status_code == 204


def test_send_dispatches_backmsg(
    client: TestClient, fake_runtime: _FakeRuntime
) -> None:
    """A BackMsg sent over HTTP reaches the runtime and replies are pollable."""
    connection_id = _connect(client)
    back_msg = BackMsg()
    back_msg.rerun_script.query_string = "foo=bar"

    response = client.post(
        f"{_BASE}/send",
        params={"connectionId": connection_id},
        content=back_msg.SerializeToString(),
    )

    assert response.status_code == 204
    assert len(fake_runtime.backmsgs) == 1
    assert fake_runtime.backmsgs[0].rerun_script.query_string == "foo=bar"

    poll_response = _poll(client, connection_id, ack=1)
    assert poll_response.headers["X-Streamlit-First-Seq"] == "2"
    assert len(_decode_frames(poll_response.content)) == 1


@pytest.mark.parametrize("endpoint", ["poll", "send"])
def test_unknown_connection_returns_gone(client: TestClient, endpoint: str) -> None:
    """Requests for unknown connections get a 410 so the client reconnects."""
    if endpoint == "poll":
        response = _poll(client, "does-not-exist")
    else:
        response = client.post(
            f"{_BASE}/send", params={"connectionId": "does-not-exist"}, content=b""
        )

    assert response.status_code == 410


def test_invalid_ack_returns_bad_request(client: TestClient) -> None:
    """A non-integer ack parameter is rejected."""
    connection_id = _connect(client)

    response = client.get(
        f"{_BASE}/poll", params={"connectionId": connection_id, "ack": "nope"}
    )

    assert response.status_code == 400


def test_disconnect_closes_connection(
    client: TestClient, fake_runtime: _FakeRuntime
) -> None:
    """Disconnecting disconnects the session and invalidates the connection."""
    connection_id = _connect(client)

    response = client.post(
        f"{_BASE}/disconnect", params={"connectionId": connection_id}
    )

    assert response.status_code == 204
    assert fake_runtime.disconnected == ["session-0"]
    assert _poll(client, connection_id).status_code == 410


@patch_config_options({"server.enableCORS": True, "server.corsAllowedOrigins": []})
def test_disallowed_origin_is_rejected(
    client: TestClient, fake_runtime: _FakeRuntime
) -> None:
    """Cross-origin requests from disallowed origins are rejected."""
    response = client.post(
        f"{_BASE}/connect", headers={"Origin": "http://evil.example.com"}
    )

    assert response.status_code == 403
    assert fake_runtime.connect_calls == []


@patch_config_options(
    {
        "server.enableCORS": True,
        "server.corsAllowedOrigins": ["http://host.example.com"],
    }
)
def test_allowed_cross_origin_gets_cors_headers(client: TestClient) -> None:
    """Allowed cross-origin requests get credentialed CORS headers."""
    origin = "http://host.example.com"

    preflight = client.options(f"{_BASE}/connect", headers={"Origin": origin})
    response = client.post(f"{_BASE}/connect", headers={"Origin": origin})

    assert preflight.status_code == 204
    assert "X-Xsrftoken" in preflight.headers["Access-Control-Allow-Headers"]
    assert response.headers["Access-Control-Allow-Origin"] == origin
    assert response.headers["Access-Control-Allow-Credentials"] == "true"


def test_reconnect_with_session_id_closes_stale_connection(
    client: TestClient, fake_runtime: _FakeRuntime
) -> None:
    """Reconnecting to a session closes the old connection for that session."""
    stale_connection_id = _connect(client)

    new_connection_id = _connect(client, **{"X-Streamlit-Session-Id": "session-0"})

    assert fake_runtime.connect_calls[-1][2] == "session-0"
    assert _poll(client, stale_connection_id).status_code == 410
    assert _poll(client, new_connection_id).status_code == 200


@patch_config_options({"server.trustedUserHeaders": {"X-User-Email": "email"}})
def test_connect_maps_trusted_user_headers(
    client: TestClient, fake_runtime: _FakeRuntime
) -> None:
    """Trusted user headers end up in the session's user info."""
    _connect(client, **{"X-User-Email": "user@example.com"})

    assert fake_runtime.connect_calls[0][1]["email"] == "user@example.com"


@patch_config_options({"global.developmentMode": True})
def test_debug_disconnect_closes_connection(
    client: TestClient, fake_runtime: _FakeRuntime
) -> None:
    """The debug disconnect message closes the HTTP connection in dev mode."""
    connection_id = _connect(client)
    back_msg = BackMsg()
    back_msg.debug_disconnect_websocket = True

    client.post(
        f"{_BASE}/send",
        params={"connectionId": connection_id},
        content=back_msg.SerializeToString(),
    )

    assert fake_runtime.disconnected == ["session-0"]
    assert _poll(client, connection_id).status_code == 410


def test_idle_connection_is_disconnected(
    fake_runtime: _FakeRuntime, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A connection without polls is closed after the idle timeout."""
    monkeypatch.setattr(
        starlette_http_stream, "HTTP_CONNECTION_IDLE_TIMEOUT_SECONDS", 0.05
    )
    app = Starlette(routes=create_http_stream_routes(fake_runtime, None))  # type: ignore[arg-type]
    with TestClient(app) as test_client:
        connection_id = _connect(test_client)
        deadline = time.monotonic() + 2
        while not fake_runtime.disconnected and time.monotonic() < deadline:
            time.sleep(0.01)

        assert fake_runtime.disconnected == ["session-0"]
        assert _poll(test_client, connection_id).status_code == 410


def test_encode_frames() -> None:
    """Frames are encoded with a 4-byte big-endian length prefix."""
    assert encode_frames([b"ab", b""]) == b"\x00\x00\x00\x02ab\x00\x00\x00\x00"
    assert encode_frames([]) == b""


@pytest.mark.parametrize(
    ("value", "expected"),
    [("auto", "auto"), ("websocket", "websocket"), ("http", "http"), ("bad", "auto")],
)
def test_get_stream_transport(value: str, expected: str) -> None:
    """Valid values are returned as-is; invalid values fall back to auto."""
    with patch_config_options({"server.streamTransport": value}):
        assert get_stream_transport() == expected


@pytest.mark.anyio
async def test_new_poll_supersedes_pending_poll() -> None:
    """Starting a new poll makes a pending poll return without messages."""
    client = HttpSessionClient(MagicMock(), on_idle=MagicMock())
    pending = asyncio.create_task(client.poll(ack=0, timeout=5))
    await asyncio.sleep(0)

    client.write_forward_msg(_forward_msg())
    newer = await client.poll(ack=0, timeout=5)

    assert await pending == (0, [])
    assert newer[0] == 1
    assert len(newer[1]) == 1
    client.close()


@pytest.mark.anyio
async def test_close_wakes_pending_poll() -> None:
    """Closing the client makes a pending poll raise."""
    client = HttpSessionClient(MagicMock(), on_idle=MagicMock())
    pending = asyncio.create_task(client.poll(ack=0, timeout=5))
    await asyncio.sleep(0)

    client.close()

    with pytest.raises(SessionClientDisconnectedError):
        await pending
    with pytest.raises(SessionClientDisconnectedError):
        client.write_forward_msg(_forward_msg())


@pytest.mark.anyio
async def test_write_forward_msg_raises_when_buffer_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A client that never acks gets disconnected once the buffer is full."""
    monkeypatch.setattr(starlette_http_stream, "WEBSOCKET_MAX_SEND_QUEUE_SIZE", 2)
    client = HttpSessionClient(MagicMock(), on_idle=MagicMock())
    client.write_forward_msg(_forward_msg())
    client.write_forward_msg(_forward_msg())

    with pytest.raises(SessionClientDisconnectedError):
        client.write_forward_msg(_forward_msg())
    assert client.is_closed
