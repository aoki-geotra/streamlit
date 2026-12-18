/**
 * Copyright (c) Streamlit Inc. (2018-2022) Snowflake Inc. (2022-2026)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { getLogger } from "loglevel"

import { buildHttpUri } from "@streamlit/utils"

import {
  HTTP_MAX_CONSECUTIVE_POLL_FAILURES,
  HTTP_POLL_RETRY_DELAY_MS,
  HTTP_POLL_TIMEOUT_MS,
  HTTP_STREAM_PATH,
} from "./constants"

const LOG = getLogger("HttpStreamSocket")

/** Response header with the sequence number of the first frame in a poll. */
const HEADER_FIRST_SEQ = "X-Streamlit-First-Seq"

/** Byte length of the length prefix of each frame in a poll response. */
const FRAME_HEADER_BYTES = 4

/** Mirrors WebSocket.readyState values. */
const READY_STATE = {
  CONNECTING: 0,
  OPEN: 1,
  CLOSED: 3,
} as const

/**
 * The subset of the WebSocket API that WebsocketConnection relies on. Both
 * the browser's WebSocket and HttpStreamSocket implement it, so the
 * connection state machine works with either transport.
 */
export interface StreamSocket {
  readonly readyState: number
  send(data: Uint8Array<ArrayBuffer>): void
  close(): void
  addEventListener<K extends keyof WebSocketEventMap>(
    type: K,
    listener: (event: WebSocketEventMap[K]) => void
  ): void
}

interface HttpStreamSocketArgs {
  /** The base URL of the Streamlit server. */
  baseUri: URL
  /** XSRF / host auth token, sent with the connect request. */
  xsrfToken?: string
  /** Session ID to reconnect to, if any. */
  lastSessionId?: string
}

/**
 * Split a poll response body into its length-prefixed frames.
 */
export function decodeFrames(buffer: ArrayBuffer): ArrayBuffer[] {
  const view = new DataView(buffer)
  const frames: ArrayBuffer[] = []
  let offset = 0
  while (offset + FRAME_HEADER_BYTES <= buffer.byteLength) {
    const length = view.getUint32(offset)
    offset += FRAME_HEADER_BYTES
    if (offset + length > buffer.byteLength) {
      throw new Error("Truncated frame in HTTP stream poll response")
    }
    frames.push(buffer.slice(offset, offset + length))
    offset += length
  }
  if (offset !== buffer.byteLength) {
    throw new Error("Trailing bytes in HTTP stream poll response")
  }
  return frames
}

class HttpStatusError extends Error {
  constructor(public readonly status: number) {
    super(`HTTP stream request failed with status ${status}`)
  }
}

const describeError = (error: unknown): string =>
  error instanceof Error ? error.message : String(error)

const sleep = (ms: number): Promise<void> =>
  new Promise(resolve => {
    // eslint-disable-next-line no-restricted-properties -- Non-React retry backoff requires a raw timer.
    globalThis.setTimeout(resolve, ms)
  })

/**
 * A WebSocket-like stream to the Streamlit server over HTTP long polling.
 *
 * Used as a fallback in environments where WebSocket connections are blocked.
 * Events follow WebSocket semantics as far as WebsocketConnection needs them:
 * - "open" once the connect request succeeded.
 * - "message" for every ForwardMsg, in order and without duplicates.
 * - "close" when the server no longer knows the connection (e.g. the session
 *   was disconnected server-side).
 * - "error" when requests keep failing.
 * Calling close() does not dispatch any event.
 */
export class HttpStreamSocket extends EventTarget implements StreamSocket {
  private state: number = READY_STATE.CONNECTING

  private connectionId?: string

  /** Sequence number of the last ForwardMsg dispatched. */
  private lastSeq = 0

  /** Chain of pending send requests, to keep BackMsgs in order. */
  private sendChain: Promise<void> = Promise.resolve()

  private readonly activeRequests = new Set<AbortController>()

  private readonly args: HttpStreamSocketArgs

  private readonly credentials: RequestCredentials

  constructor(args: HttpStreamSocketArgs) {
    super()
    this.args = args
    this.credentials =
      args.baseUri.origin === globalThis.location?.origin
        ? "same-origin"
        : "include"
    globalThis.addEventListener?.("pagehide", this.handlePageHide)
    void this.connect()
  }

  public get readyState(): number {
    return this.state
  }

  public override addEventListener<K extends keyof WebSocketEventMap>(
    type: K,
    listener: (event: WebSocketEventMap[K]) => void
  ): void {
    super.addEventListener(type, listener as EventListener)
  }

  public send(data: Uint8Array<ArrayBuffer>): void {
    if (this.state !== READY_STATE.OPEN) {
      return
    }
    // Copy the data since the caller may reuse the underlying buffer.
    const body = data.slice()
    this.sendChain = this.sendChain
      .then(async () => {
        if (this.state !== READY_STATE.OPEN) {
          return
        }
        const response = await this.request("send", {
          method: "POST",
          headers: { "Content-Type": "application/octet-stream" },
          body,
        })
        if (response.status === 410) {
          this.handleServerClosed()
        } else if (!response.ok) {
          throw new HttpStatusError(response.status)
        }
      })
      .catch((error: unknown) => this.handleFailure(error))
  }

  public close(): void {
    if (this.state === READY_STATE.CLOSED) {
      return
    }
    this.shutDown()
    this.sendDisconnect()
  }

  private async connect(): Promise<void> {
    const headers: Record<string, string> = {}
    if (this.args.xsrfToken) {
      headers["X-Xsrftoken"] = this.args.xsrfToken
    }
    if (this.args.lastSessionId) {
      headers["X-Streamlit-Session-Id"] = this.args.lastSessionId
    }

    try {
      const response = await this.request("connect", {
        method: "POST",
        headers,
      })
      if (!response.ok) {
        throw new HttpStatusError(response.status)
      }
      const { connectionId } = (await response.json()) as {
        connectionId: string
      }
      if (this.state !== READY_STATE.CONNECTING) {
        // We were closed while connecting; release the server connection.
        this.connectionId = connectionId
        this.sendDisconnect()
        return
      }
      this.connectionId = connectionId
      this.state = READY_STATE.OPEN
      this.dispatchEvent(new Event("open"))
      void this.pollLoop()
    } catch (error) {
      this.handleFailure(error)
    }
  }

  private async pollLoop(): Promise<void> {
    let consecutiveFailures = 0

    while (this.state === READY_STATE.OPEN) {
      try {
        const response = await this.request(
          "poll",
          { method: "GET", cache: "no-store" },
          { ack: String(this.lastSeq) },
          HTTP_POLL_TIMEOUT_MS
        )

        if (response.status === 410) {
          this.handleServerClosed()
          return
        }
        if (!response.ok) {
          throw new HttpStatusError(response.status)
        }
        if (response.status !== 204) {
          const firstSeq = Number(response.headers.get(HEADER_FIRST_SEQ))
          if (!Number.isInteger(firstSeq) || firstSeq < 1) {
            throw new Error("Missing sequence number in poll response")
          }
          this.dispatchFrames(firstSeq, await response.arrayBuffer())
        }
        consecutiveFailures = 0
      } catch (error) {
        if (this.state !== READY_STATE.OPEN) {
          return
        }
        consecutiveFailures += 1
        LOG.warn(
          `HTTP stream poll failed (${consecutiveFailures}): ${describeError(error)}`
        )
        if (consecutiveFailures >= HTTP_MAX_CONSECUTIVE_POLL_FAILURES) {
          this.handleFailure(error)
          return
        }
        await sleep(HTTP_POLL_RETRY_DELAY_MS * consecutiveFailures)
      }
    }
  }

  private dispatchFrames(firstSeq: number, body: ArrayBuffer): void {
    decodeFrames(body).forEach((data, index) => {
      const seq = firstSeq + index
      // Frames we already dispatched are re-sent when a previous ack got
      // lost; skip them. Stop if the socket got closed by a listener.
      if (seq <= this.lastSeq || this.state !== READY_STATE.OPEN) {
        return
      }
      this.lastSeq = seq
      this.dispatchEvent(new MessageEvent("message", { data }))
    })
  }

  private async request(
    endpoint: string,
    init: RequestInit,
    params: Record<string, string> = {},
    timeoutMs?: number
  ): Promise<Response> {
    const url = new URL(
      buildHttpUri(this.args.baseUri, `${HTTP_STREAM_PATH}/${endpoint}`)
    )
    if (this.connectionId) {
      url.searchParams.set("connectionId", this.connectionId)
    }
    Object.entries(params).forEach(([key, value]) =>
      url.searchParams.set(key, value)
    )

    const controller = new AbortController()
    this.activeRequests.add(controller)
    const timeoutId =
      timeoutMs === undefined
        ? undefined
        : // eslint-disable-next-line no-restricted-properties -- Non-React request timeout requires a raw timer.
          globalThis.setTimeout(() => controller.abort(), timeoutMs)

    try {
      return await fetch(url, {
        ...init,
        credentials: this.credentials,
        signal: controller.signal,
      })
    } finally {
      globalThis.clearTimeout(timeoutId)
      this.activeRequests.delete(controller)
    }
  }

  private sendDisconnect(): void {
    if (!this.connectionId) {
      return
    }
    const url = new URL(
      buildHttpUri(this.args.baseUri, `${HTTP_STREAM_PATH}/disconnect`)
    )
    url.searchParams.set("connectionId", this.connectionId)
    this.connectionId = undefined
    // keepalive lets the request outlive the page (e.g. on pagehide).
    fetch(url, {
      method: "POST",
      credentials: this.credentials,
      keepalive: true,
    }).catch(() => {
      // Best effort: the server closes idle connections on its own.
    })
  }

  private shutDown(): void {
    this.state = READY_STATE.CLOSED
    this.activeRequests.forEach(controller => controller.abort())
    this.activeRequests.clear()
    globalThis.removeEventListener?.("pagehide", this.handlePageHide)
  }

  private handleServerClosed(): void {
    if (this.state === READY_STATE.CLOSED) {
      return
    }
    this.connectionId = undefined
    this.shutDown()
    this.dispatchEvent(new CloseEvent("close"))
  }

  private handleFailure(error: unknown): void {
    if (this.state === READY_STATE.CLOSED) {
      return
    }
    LOG.error(`HTTP stream connection failed: ${describeError(error)}`)
    this.shutDown()
    this.sendDisconnect()
    this.dispatchEvent(new Event("error"))
  }

  /**
   * Release the server connection when the page is hidden (navigation, tab
   * close, or bfcache). We report it as a close so that the connection is
   * re-established if the page is restored from the bfcache.
   */
  private readonly handlePageHide = (): void => {
    this.sendDisconnect()
    this.handleServerClosed()
  }
}
