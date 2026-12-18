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


"""E2E tests for the HTTP long-polling fallback used when WebSockets are blocked."""

from __future__ import annotations

from typing import TYPE_CHECKING

from e2e_playwright.conftest import build_app_url, wait_for_app_loaded
from e2e_playwright.shared.app_utils import (
    click_button,
    expect_markdown,
    get_text_input,
)

if TYPE_CHECKING:
    from playwright.sync_api import Page, Request

# Simulates a proxy that blocks WebSocket upgrades: every connection to the
# Streamlit stream endpoint fails right away. Attempts are counted in
# window.__stStreamWebsocketAttempts.
_BLOCK_STREAM_WEBSOCKETS_SCRIPT = """
(() => {
  const OriginalWebSocket = window.WebSocket
  window.__stStreamWebsocketAttempts = 0
  class BlockedWebSocket extends EventTarget {
    constructor(url) {
      super()
      this.url = String(url)
      this.readyState = 0
      this.binaryType = "blob"
      window.__stStreamWebsocketAttempts += 1
      setTimeout(() => {
        this.readyState = 3
        this.dispatchEvent(new Event("error"))
        this.dispatchEvent(new CloseEvent("close", { code: 1006 }))
      }, 0)
    }
    send() {}
    close() { this.readyState = 3 }
  }
  window.WebSocket = function (url, protocols) {
    return /\\/_stcore\\/stream$/.test(String(url))
      ? new BlockedWebSocket(url)
      : new OriginalWebSocket(url, protocols)
  }
})()
"""


def _websocket_attempts(page: Page) -> int:
    return int(page.evaluate("window.__stStreamWebsocketAttempts"))


def test_app_falls_back_to_http_long_polling_when_websockets_are_blocked(
    page: Page, app_base_url: str
) -> None:
    """The app connects via HTTP long polling and stays fully interactive."""
    page.add_init_script(_BLOCK_STREAM_WEBSOCKETS_SCRIPT)

    http_stream_requests: list[str] = []

    def _record(request: Request) -> None:
        if "/_stcore/stream/http/" in request.url:
            http_stream_requests.append(request.url)

    page.on("request", _record)

    page.goto(build_app_url(app_base_url))
    wait_for_app_loaded(page)
    expect_markdown(page, "count: 0")
    assert _websocket_attempts(page) >= 1
    assert any("/_stcore/stream/http/connect" in url for url in http_stream_requests)

    # Widget interactions are sent over HTTP, trigger reruns, and session state
    # survives across reruns.
    click_button(page, "Increment")
    expect_markdown(page, "count: 1")
    click_button(page, "Increment")
    expect_markdown(page, "count: 2")

    text_input = get_text_input(page, "Name").locator("input")
    text_input.fill("Streamlit")
    text_input.press("Enter")
    expect_markdown(page, "hello: Streamlit")
    assert any("/_stcore/stream/http/send" in url for url in http_stream_requests)

    # After falling back once, a reload in the same tab goes straight to HTTP
    # long polling instead of waiting for WebSockets to fail again.
    page.reload()
    wait_for_app_loaded(page)
    click_button(page, "Increment")
    expect_markdown(page, "count: 1")
    assert _websocket_attempts(page) == 0
