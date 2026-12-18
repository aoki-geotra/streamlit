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

import { HTTP_MAX_CONSECUTIVE_POLL_FAILURES } from "./constants"
import { decodeFrames, HttpStreamSocket } from "./HttpStreamSocket"

type FetchCall = { url: URL; init: RequestInit }
type Responder = (call: FetchCall) => Promise<Response>

const requestUrl = (input: RequestInfo | URL): string =>
  input instanceof Request ? input.url : input.toString()

/** Encode payloads as length-prefixed frames, like the server does. */
function encodeFrames(...payloads: number[][]): ArrayBuffer {
  const total = payloads.reduce((sum, p) => sum + 4 + p.length, 0)
  const buffer = new ArrayBuffer(total)
  const view = new DataView(buffer)
  const bytes = new Uint8Array(buffer)
  let offset = 0
  payloads.forEach(payload => {
    view.setUint32(offset, payload.length)
    bytes.set(payload, offset + 4)
    offset += 4 + payload.length
  })
  return buffer
}

function framesResponse(firstSeq: number, ...payloads: number[][]): Response {
  return new Response(encodeFrames(...payloads), {
    status: 200,
    headers: { "X-Streamlit-First-Seq": String(firstSeq) },
  })
}

/** A poll response that never resolves unless the request is aborted. */
function pendingUntilAborted({ init }: FetchCall): Promise<Response> {
  return new Promise((_resolve, reject) => {
    init.signal?.addEventListener("abort", () =>
      reject(new DOMException("aborted", "AbortError"))
    )
  })
}

const connectResponse = (): Promise<Response> =>
  Promise.resolve(
    new Response(JSON.stringify({ connectionId: "conn-1" }), { status: 200 })
  )

/**
 * Install a fetch mock that routes requests by endpoint. Poll responses are
 * consumed from the given list; once exhausted, polls hang until aborted.
 */
function mockFetch({
  connect = connectResponse,
  polls = [],
  send = () => Promise.resolve(new Response(null, { status: 204 })),
}: {
  connect?: Responder
  polls?: Responder[]
  send?: Responder
} = {}): { calls: FetchCall[] } {
  const calls: FetchCall[] = []
  const pollQueue = [...polls]
  vi.spyOn(globalThis, "fetch").mockImplementation((input, init = {}) => {
    const call = { url: new URL(requestUrl(input)), init }
    calls.push(call)
    const endpoint = call.url.pathname.split("/").pop()
    switch (endpoint) {
      case "connect":
        return connect(call)
      case "poll":
        return (pollQueue.shift() ?? pendingUntilAborted)(call)
      case "send":
        return send(call)
      default:
        return Promise.resolve(new Response(null, { status: 204 }))
    }
  })
  return { calls }
}

const callsTo = (calls: FetchCall[], endpoint: string): FetchCall[] =>
  calls.filter(c => c.url.pathname.endsWith(`/${endpoint}`))

function createSocket(
  overrides: Partial<ConstructorParameters<typeof HttpStreamSocket>[0]> = {}
): HttpStreamSocket {
  return new HttpStreamSocket({
    baseUri: new URL(`${window.location.origin}/app/`),
    ...overrides,
  })
}

/** Collect events of the given types dispatched by the socket. */
function recordEvents(socket: HttpStreamSocket): string[] {
  const events: string[] = []
  ;(["open", "close", "error"] as const).forEach(type =>
    socket.addEventListener(type, () => events.push(type))
  )
  socket.addEventListener("message", event =>
    events.push(`message:${Array.from(new Uint8Array(event.data)).join(",")}`)
  )
  return events
}

describe("HttpStreamSocket", () => {
  afterEach(() => {
    vi.restoreAllMocks()
    vi.useRealTimers()
  })

  it("connects with auth headers and dispatches open", async () => {
    const { calls } = mockFetch()
    const socket = createSocket({
      xsrfToken: "xsrf-token",
      lastSessionId: "session-1",
    })
    const events = recordEvents(socket)

    await vi.waitFor(() => expect(events).toEqual(["open"]))

    const [connect] = callsTo(calls, "connect")
    expect(connect.url.pathname).toBe("/app/_stcore/stream/http/connect")
    expect(connect.init.method).toBe("POST")
    expect(connect.init.headers).toEqual({
      "X-Xsrftoken": "xsrf-token",
      "X-Streamlit-Session-Id": "session-1",
    })
    expect(connect.init.credentials).toBe("same-origin")
    expect(socket.readyState).toBe(1)
    socket.close()
  })

  it("omits auth headers that aren't set and uses credentials cross-origin", async () => {
    const { calls } = mockFetch()
    const socket = createSocket({
      baseUri: new URL("https://other.example.com/"),
    })
    const events = recordEvents(socket)

    await vi.waitFor(() => expect(events).toEqual(["open"]))

    const [connect] = callsTo(calls, "connect")
    expect(connect.init.headers).toEqual({})
    expect(connect.init.credentials).toBe("include")
    socket.close()
  })

  it("dispatches polled messages in order, acks them, and skips duplicates", async () => {
    const { calls } = mockFetch({
      polls: [
        () => Promise.resolve(framesResponse(1, [1], [2])),
        // A retransmission that overlaps with already-dispatched messages.
        () => Promise.resolve(framesResponse(2, [2], [3])),
        () => Promise.resolve(new Response(null, { status: 204 })),
      ],
    })
    const socket = createSocket()
    const events = recordEvents(socket)

    await vi.waitFor(() => expect(callsTo(calls, "poll")).toHaveLength(4))

    expect(events).toEqual(["open", "message:1", "message:2", "message:3"])
    expect(
      callsTo(calls, "poll").map(c => c.url.searchParams.get("ack"))
    ).toEqual(["0", "2", "3", "3"])
    expect(
      callsTo(calls, "poll").every(
        c => c.url.searchParams.get("connectionId") === "conn-1"
      )
    ).toBe(true)
    socket.close()
  })

  it("dispatches close (not error) when the server no longer knows the connection", async () => {
    mockFetch({
      polls: [() => Promise.resolve(new Response(null, { status: 410 }))],
    })
    const socket = createSocket()
    const events = recordEvents(socket)

    await vi.waitFor(() => expect(events).toEqual(["open", "close"]))
    expect(socket.readyState).toBe(3)
  })

  it("dispatches error when the connect request fails", async () => {
    mockFetch({
      connect: () => Promise.resolve(new Response(null, { status: 403 })),
    })
    const socket = createSocket()
    const events = recordEvents(socket)

    await vi.waitFor(() => expect(events).toEqual(["error"]))
    expect(socket.readyState).toBe(3)
  })

  it("retries failed polls and dispatches error after too many failures", async () => {
    vi.useFakeTimers()
    const failingPoll = (): Promise<Response> =>
      Promise.reject(new TypeError("Failed to fetch"))
    const { calls } = mockFetch({
      polls: Array(HTTP_MAX_CONSECUTIVE_POLL_FAILURES).fill(failingPoll),
    })
    const socket = createSocket()
    const events = recordEvents(socket)

    await vi.runAllTimersAsync()

    expect(callsTo(calls, "poll")).toHaveLength(
      HTTP_MAX_CONSECUTIVE_POLL_FAILURES
    )
    expect(events).toEqual(["open", "error"])
    // The server connection is released on failure.
    expect(callsTo(calls, "disconnect")).toHaveLength(1)
  })

  it("recovers when a poll fails fewer times than the limit", async () => {
    vi.useFakeTimers()
    mockFetch({
      polls: [
        () => Promise.reject(new TypeError("Failed to fetch")),
        () => Promise.resolve(framesResponse(1, [7])),
      ],
    })
    const socket = createSocket()
    const events = recordEvents(socket)

    await vi.advanceTimersByTimeAsync(5000)

    expect(events).toEqual(["open", "message:7"])
    socket.close()
  })

  it("sends BackMsgs in order, one request at a time", async () => {
    let releaseFirstSend: () => void = () => {}
    const sendBodies: number[][] = []
    const { calls } = mockFetch({
      send: ({ init }) => {
        sendBodies.push(Array.from(init.body as Uint8Array))
        if (sendBodies.length === 1) {
          return new Promise(resolve => {
            releaseFirstSend = () =>
              resolve(new Response(null, { status: 204 }))
          })
        }
        return Promise.resolve(new Response(null, { status: 204 }))
      },
    })
    const socket = createSocket()
    const events = recordEvents(socket)
    await vi.waitFor(() => expect(events).toEqual(["open"]))

    socket.send(new Uint8Array([1]))
    socket.send(new Uint8Array([2]))

    await vi.waitFor(() => expect(sendBodies).toEqual([[1]]))
    releaseFirstSend()
    await vi.waitFor(() => expect(sendBodies).toEqual([[1], [2]]))

    const [firstSend] = callsTo(calls, "send")
    expect(firstSend.init.method).toBe("POST")
    expect(firstSend.url.searchParams.get("connectionId")).toBe("conn-1")
    socket.close()
  })

  it("ignores send before the connection is open", () => {
    const { calls } = mockFetch({ connect: pendingUntilAborted })
    const socket = createSocket()

    socket.send(new Uint8Array([1]))

    expect(callsTo(calls, "send")).toHaveLength(0)
    socket.close()
  })

  it("close aborts the pending poll, releases the connection, and dispatches nothing", async () => {
    const { calls } = mockFetch()
    const socket = createSocket()
    const events = recordEvents(socket)
    await vi.waitFor(() => expect(callsTo(calls, "poll")).toHaveLength(1))

    socket.close()

    await vi.waitFor(() =>
      expect(callsTo(calls, "disconnect")).toHaveLength(1)
    )
    const [poll] = callsTo(calls, "poll")
    expect(poll.init.signal?.aborted).toBe(true)
    const [disconnect] = callsTo(calls, "disconnect")
    expect(disconnect.init.keepalive).toBe(true)
    expect(disconnect.url.searchParams.get("connectionId")).toBe("conn-1")
    expect(events).toEqual(["open"])
    expect(socket.readyState).toBe(3)
  })

  it("closes and reports close on pagehide so the page can reconnect", async () => {
    const { calls } = mockFetch()
    const socket = createSocket()
    const events = recordEvents(socket)
    await vi.waitFor(() => expect(events).toEqual(["open"]))

    window.dispatchEvent(new Event("pagehide"))

    expect(events).toEqual(["open", "close"])
    expect(callsTo(calls, "disconnect")).toHaveLength(1)
  })
})

describe("decodeFrames", () => {
  it("splits length-prefixed frames, including empty ones", () => {
    const frames = decodeFrames(encodeFrames([1, 2], [], [3]))

    expect(frames.map(f => Array.from(new Uint8Array(f)))).toEqual([
      [1, 2],
      [],
      [3],
    ])
  })

  it("returns no frames for an empty body", () => {
    expect(decodeFrames(new ArrayBuffer(0))).toEqual([])
  })

  it("throws on a truncated frame", () => {
    const truncated = encodeFrames([1, 2, 3]).slice(0, 6)

    expect(() => decodeFrames(truncated)).toThrow("Truncated frame")
  })
})
