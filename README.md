# studer-scom-mux

Python package: **`scomproxy`**. GitHub repo name is for search; do not rename the module, loggers, or `SCOMPROXY_*` env.

Mux relay for the Studer SCOM bus. Docker image next to Home Assistant. We do not drop frames. We do not interpret flags or payloads. We serialise **complete SCOM frames** onto one Moxa/UART and fan them to many TCP clients.

This file is the **mux, Connection, FIFO, and wait** layer. Frame bytes, residual parse, checksums, and the drop-1 loop live in [docs/protocol/README.md](docs/protocol/README.md). Do not copy hass-studer-xcom / pystuderxcom `_parse_package`.

Anko Hanse (the HA integration this house uses):

- https://github.com/ankohanse/hass-studer-xcom
- HA thread for that integration (this is the more correct one): https://community.home-assistant.io/t/studer-innotec-custom-integration/769907
- Earlier portal REST thread (same author, not the LAN integration): https://community.home-assistant.io/t/read-studer-parameters-via-xcom-lan-and-rest-sensor/597933

Our posts asking him to consider the mux inside `hass-studer-xcom` (so a second process is not needed):

- GitHub issue: https://github.com/ankohanse/hass-studer-xcom/issues/57
- HA comment on that thread: https://community.home-assistant.io/t/studer-innotec-custom-integration/769907/2

Python 3 asyncio. `asyncio.Queue.get` / `put` is the FIFO and the wait (idle sleeps; this is not a polling thread). Incoming occupancy uses a semaphore after each send on the UART Connection.

### This slice (run)

Official listener **4002** only (house compose). HA stays on **4001**. Outgoing: (1) Studer cloud `xcom.studer-innotec.com:83`, source id 1, no `src_override`; (2) HA plugin `host.docker.internal:4001`, `src_override` 10. HA `studer_xcom` stays disabled until we turn it on. Dial only while incoming is up. Do not enable SOC.

Load-test dock (never house **4002**): [docker-compose.test.yml](docker-compose.test.yml). House skill: `homeassistant/.cursor/skills/scom-test/SKILL.md`.

| Port | Where | Role |
| --- | --- | --- |
| 4002 | House `scomproxy` | Official incoming. Do not use for tests. |
| 4010 | Test container, published | Incoming. PC Moxa mock **connects in**. |
| 4011 | PC only, not mapped | DTE src 1. Mux **dials** `host.docker.internal:4011`. |
| 4012 | PC only, not mapped | DTE `src_override` 10. Mux **dials** `:4012`. |

Docker is mux only. The PC harness (`python -m tests.load_mux` from `scomproxy/`) is the Moxa client and the two DTE servers.

```
python -m unittest tests.test_parser tests.test_mux
docker compose -p scomproxy-test -f docker-compose.test.yml up -d --build
python -m tests.load_mux
python -m tests.load_mux --payload-bytes 4096
```

---

## What this multiplexer is

This is **packet multiplexing**, not byte multiplexing.

The Moxa is one RS-232/TCP byte pipe to the Xcom-232i. Studer cloud and Home Assistant are two (later more) TCP clients that each believe they own that pipe. If those sockets write at the same time, TCP delivers a **byte-interleaved** stream to the UART. SCOM frames die: SOF in the middle of another header, checksums fail, Xcom stays silent.

A working mux for this class of bus (same pattern as a Modbus RTU multi-master gateway, a print server, or any HDLC/PDU mux) does four things only:

1. **Reassemble** a complete PDU on each client (our residual parser).
2. **Queue** those PDUs in FIFO order toward the shared link.
3. **Transmit** with **one writer** on that link: the entire PDU, then the next. Never two `send`s of different frames overlapping. The writer **sleeps on a semaphore** until a frame is queued — it does not poll the FIFO.
4. **Demultiplex** replies to the client that owns them (here: SCOM `dst` after we patched `src` on the way out).

It is **not** a byte splice (`socat`, naive `ser2net` fan-out). It is **not** an SCOM interpreter. It does not read `object_type`, `service_id`, or `frame_flags` to decide forward vs drop. File-transfer (`0x0101`) frames are still frames; they go through the same FIFOs.

**NOTE (future):** Xcom has one file-transfer slot on dst 501 (`0x0101`, spec V1.6.32 §4.8 / `0x002E` on a wrong property while a transfer is open). We do **not** block that now. We may later need to **block concurrent file access** — a second `0x0101` to 501 while one transfer is already in flight. That is not “block all frames during datalog.” Other object types on other dsts are untested. Do not add this until we decide we need it.

Industry gateways that share one serial slave among many TCP masters also keep **one outstanding request** on the wire: send, wait for a complete response or timeout, then take the next queued request. Xcom is request/response (DTE asks, gateway answers, spec up to 2 s). Occupancy timeout is **5 s** so a late reply is not overlapped by the next send. We do that occupancy rule on the **incoming** link without decoding the payload. That is still a mux, not a filter.

---

## Objects

### Frame

Opaque `bytes` of length `14 + N + 2` that already passed residual parse. The mux may read `src_addr` / `dst_addr` (little-endian at known offsets) to route and to apply `src_override`. It does not parse the payload. After an address rewrite, recompute **header checksum only**.

### Parser (one per Connection)

Owned by the Connection. **Only that Connection’s receive task** calls it. `feed(bytes) -> list of Frames`. Buffer and `last_rx` stay inside. Full rules: [docs/protocol/README.md](docs/protocol/README.md). On socket replace: `reset()` (empty buffer, clear `last_rx`).

### Connection

One per TCP session. Either:

- **Incoming:** accepted Moxa on the listener. Config created on accept. There is **at most one**.
- **Outgoing:** cloud, HA, later others. Config is a row from the outgoing list (`id`, host, port, `src_override`, `enabled`).

Each Connection has:

| Piece | Rule |
| --- | --- |
| Socket | One fd. Incoming never dials. Outgoing dials and reconnects. |
| Parser | One instance. Receive task only. |
| `received` | **FIFO** of complete frames **from** the peer. Parser enqueues. Mux dequeues. Nobody else. |
| `tx_sem` | Counting **semaphore**, count = frames waiting in `transmit`. Writer `P()`s. Enqueue `V()`s. Idle writer sleeps here — **zero CPU**. |
| `transmit` | **FIFO** of complete frames **to** the peer. Mux (and only mux) enqueues, then `V(tx_sem)`. Writer `P()`s, then dequeues **one** frame, writes it to completion. **Never** `send` two frames in parallel. **Never** `send` from the mux, the receive path, or a second writer. |
| Receive task | Wait on socket readable (`recv` / epoll). Not a `sleep(1)` poll of the fd. On bytes: stamp, `parser.feed`, enqueue each frame on `received`, then `V(mux_sem)`. On 0 / error: dead. |
| Write task | `P(tx_sem)` (sleep until work). Dequeue one frame. `write_frame` until all bytes leave `send`. Repeat. One writer per Connection, parked when the FIFO is empty. |

`received` and `transmit` are **FIFO**. Not a priority heap. Not a mailbox that overwrites. Head of `transmit` is the next bytes on the wire, in enqueue order.

**Do not service a FIFO by spinning.** Wrong: `while True: if queue: send; else: sleep(0)` — that is polling and burns a core. Right: counting semaphore (or the same primitive: blocking queue, condition, Go channel). `P` sleeps in the kernel / scheduler until `V`. Count must stay equal to queue depth: every successful enqueue `V`s once; every `P` is followed by one dequeue. `flush()` on disconnect empties the FIFO **and** resets the semaphore to 0.

Bound the queues (example: 32 frames). If full: **do not block the parser forever**; log and drop the new frame (or the oldest — pick one and keep it). Do not `V` if you did not enqueue. Unbounded queues turn a stuck peer into RAM death. On disconnect: **flush both FIFOs and both semaphores**.

External entities put work on a Connection by enqueueing `transmit` **through the mux**, not by writing the socket.

### connection_multiplexer

One process-wide mux. It does **not** own sockets. It does **not** parse. It only moves complete frames.

It does **not** poll every `received` FIFO in a loop. That is the same CPU waste as a polling writer.

- Process-wide counting semaphore **`mux_sem`**: count = unread frames sitting in **any** Connection’s `received`.
- Receive path: after each enqueue on `received`, `V(mux_sem)`.
- Mux task: `P(mux_sem)` (sleeps while the house is quiet), then take **one** frame from a non-empty `received` (fair round-robin so cloud does not starve HA), route it, enqueue the destination `transmit`, `V` that Connection’s `tx_sem`.
- If `P` woke and every `received` is empty (flush raced): that is a lost count; loop on `P` again. Do not spin.

**Only the mux** dequeues `received` and enqueues `transmit`. Receive tasks do not write another Connection’s socket. Write tasks do not route.

---

## Cooperative wait (semaphores, not polling)

“One OS thread per queue, looping until data appears” is polling. It keeps a runnable thread per Connection even when the UART is idle, and the mux scanning `received` FIFOs is another hot loop. Idle scomproxy must sit in the scheduler with **no runnable workers**.

**Cooperative tasks on a small pool** (one event loop, or a handful of workers — not `2 × Connection` kernel threads). A task that has nothing to do **yields**: `P(semaphore)`, or wait-for-readable on the socket. The scheduler runs whoever was `V`’d or whose fd woke. That is cooperative multitasking; CPU thread count stays bounded.

Per Connection, while the socket is up:

```
recv wait (epoll) --> parser.feed --> received FIFO --> V(mux_sem)
mux: P(mux_sem) --> dequeue received --> enqueue dest transmit --> V(tx_sem)
write: P(tx_sem) --> dequeue transmit --> send full frame
```

Still **one logical writer per Connection** (incoming’s writer is the UART serializer). Still **one logical mux**. They are tasks that park, not busy threads.

Wrong:

- `while True: peek FIFO; if empty: continue` (or `sleep(0)` / `sleep(1)`). That is polling.
- Mux `for conn in connections: if received: ...` on a timer.
- Several tasks `send()` on the same socket.
- Mux calling `socket.send` “to be faster”.
- Parser shared across Connections, or one global parse buffer.
- Short `send()` then starting the next frame.
- `V` without an enqueue, or enqueue without `V`.
- An OS thread blocked in a tight empty-queue loop per Connection.

Right:

- Counting semaphore (or equivalent blocking primitive). Idle = sleep.
- `write_frame(fd, bytes)`: while unsent, `n = send(remaining)`; if `n <= 0`, dead.
- Incoming `transmit` + `tx_sem` is the **only** path onto the UART.
- Socket I/O waits on readable/writable, same as the semaphores: no poll of `recv` returning EAGAIN in a userspace spin.

```mermaid
flowchart TB
  subgraph cloudConn [Outgoing Studer cloud]
    cR[recv wait + parser]
    cRQ[received FIFO]
    cTQ[transmit FIFO]
    cS[tx_sem]
    cW[write task P tx_sem]
    cR --> cRQ
    cTQ --> cW
    cS --> cW
  end

  subgraph haConn [Outgoing Home Assistant]
    hR[recv wait + parser]
    hRQ[received FIFO]
    hTQ[transmit FIFO]
    hS[tx_sem]
    hW[write task P tx_sem]
    hR --> hRQ
    hTQ --> hW
    hS --> hW
  end

  subgraph inConn [Incoming Moxa]
    iR[recv wait + parser]
    iRQ[received FIFO]
    iTQ[transmit FIFO]
    iS[tx_sem]
    iW["write task P tx_sem — UART serializer"]
    iR --> iRQ
    iTQ --> iW
    iS --> iW
  end

  MuxSem[mux_sem]
  Mux["mux task: P mux_sem then route"]

  cRQ -->|V mux_sem| MuxSem
  hRQ -->|V mux_sem| MuxSem
  iRQ -->|V mux_sem| MuxSem
  MuxSem --> Mux
  Mux -->|"enqueue + V tx_sem"| iTQ
  Mux -->|"dst 1 + V tx_sem"| cTQ
  Mux -->|"dst 10 then dst→1 + V tx_sem"| hTQ
```

---

## Routing (three nodes)

```mermaid
flowchart LR
  Cloud["Studer cloud<br/>outgoing<br/>source id 1"]
  Incoming["Incoming<br/>Moxa ↔ Studer"]
  HA["Home Assistant<br/>outgoing<br/>src override 10"]

  Cloud -->|"mux: received → transmit<br/>src 1 unchanged"| Incoming
  HA -->|"mux: received → transmit<br/>patch src 10"| Incoming
  Incoming -->|"mux: received, dst 1<br/>→ cloud transmit"| Cloud
  Incoming -->|"mux: received, dst 10<br/>→ HA transmit"| HA
```

**Toward the Studer (outgoing `received` → incoming `transmit`):**

1. Take the complete frame.
2. If that outgoing row has `src_override` (HA `10`), set `src_addr` to that value and recompute the header checksum. Cloud `src_override` empty: leave `src` (Studer DTE `1`).
3. Enqueue on that outgoing client’s **UART wait queue**. The UART scheduler sends the next frame only after the previous occupancy wait. Each outgoing client has a priority **level**: a lower number is higher priority. Levels need not start at `0` and need not be sequential; `5`, then `9`, then `255` is valid. The scheduler serves the lowest level that has frames waiting, and takes turns among clients on that same level. That level’s queues are emptied before the next waiting level. Studer cloud (`dte-1`) is level `0`. Home Assistant is level `1`. Replies from the Moxa still go immediately to the matching outgoing `transmit`.

**Toward the clients (incoming `received` → outgoing `transmit`):**

Xcom copies the request **src** into the reply **dst**. Route on **dst**, never on src (src is 101/501/…).

1. Read `dst` **before** any rewrite.
2. Find the outgoing Connection whose effective source id equals that dst (`1` → cloud, `10` → HA).
3. If that Connection has `src_override` and `dst` equals it: set `dst` to `1` and recompute header checksum so HA sees the address it would have seen without the proxy. **Lookup first, patch second.** Patch-then-lookup would send HA replies to the cloud.
4. Enqueue on that outgoing `transmit`.

No matching outgoing, or that outgoing is down: log and drop. Do not send it to the cloud “just in case”.

---

## Incoming occupancy (one outstanding UART exchange)

Frame-atomic writes are necessary and not sufficient. Xcom is one gateway on one UART. A second request while it is still answering the first can yield `GATEWAY_BUSY`, a confused file-transfer state machine, or a reply that is merely late.

Incoming write task:

1. `P(tx_sem)`, dequeue one frame from `transmit`.
2. Write every byte of it.
3. **Do not `P` the next frame** until either:
   - the incoming receive path has enqueued one complete frame on `received` (any valid SCOM frame — we do not match object types), or
   - **5 s** have passed (`SCOMPROXY_OCCUPANCY_S`; spec reply window is 2 s).
4. Then `P` again for the next `transmit` head.

Occupancy wait is another **semaphore or timed `P`**, not a 2 s sleep that ignores an early reply, and not a poll of `received`. Receive path `V`s occupancy when it enqueues. This is occupancy of the **link**, not payload inspection. A long portal `0x0101` pull is still forwarded. See the NOTE above on **concurrent file access**.

Outgoing write tasks do **not** wait for a reply. They `P(tx_sem)` and drain `transmit` frame-atomically toward HA or the cloud.

---

## Connection management

Each Connection owns its TCP session. Keep the same Connection object across reconnects (`id`, `src_override`, the FIFO objects) so routes stay valid.

Dead: `recv` returns 0, write error, connect error, peer reset. **TCP keepalive** on every socket so half-open dies in seconds, not after Moxa **TCP alive check** (factory **7 min**, `0` = never).

**Incoming presence gates outgoing.** The mux is the Moxa. If the incoming socket is down, HA and the portal must not keep a live TCP session or they will send and time out. After incoming is gone for `incoming_holdoff_s` (default **1 s**), close every outgoing Connection. When incoming attaches again, start the dial loops. Occupancy timeout is not “Moxa missing.” A second accept on incoming within the hold-off is a Moxa replace, not a teardown.

On disconnect or that outgoing teardown, before a new socket:

1. Stop that Connection’s receive and write tasks. Unblock any `P` so they do not hang.
2. **Parser `reset()`**.
3. **Flush that Connection’s `transmit` and occupancy semaphore.** Drain shared `mux_in` (`received`) on incoming-loss teardown so no frame is replayed on the next TCP session (including a portal file transfer).

While incoming is down (during the hold-off, before teardown): drop DTE frames (log). After teardown the DTE sockets are closed, so HA/cloud stop sending.

### Incoming — listen only

Moxa NPort **TCP Client**, typically **Startup/None**. We bind for process lifetime (`SO_REUSEADDR`). Accept attaches the **one** incoming Connection. A second accept **replaces** the old socket (Moxa recovered). Two incoming Connections would be two writers toward one UART.

### Outgoing — dial only while incoming is up

We are the TCP client. HA and the portal are servers. Do not dial, and do not stay connected, unless incoming is attached.

| Peer | Their behaviour | Ours |
| --- | --- | --- |
| Studer cloud (`xcom.studer-innotec.com:83` once copied from the Moxa dest) | Long-lived client session (today’s Moxa dest 1). | Dial; redial until disabled; DNS every attempt. |
| HA `studer_xcom` | `AsyncXcomApiTcp(SERVER, 4001)`. `start()` waits **30 s** (`START_TIMEOUT`) or `ConfigEntryNotReady`. Does not dial us. Reload opens another 30 s window. Accept callback replaces reader/writer. | Be connected inside that window. Close the old fd before redial. |

Retry: immediate, then 1 s, 2 s, 4 s, cap **5 s**. Connect timeout ~**10 s**. `enabled: false` or remove: close, stop retry. Host/port upsert: close, dial new. Docker restart is not the reconnect strategy.

```mermaid
flowchart TD
  start[Outgoing enabled]
  dial[Dial host:port]
  up[Socket up: receive and write tasks wait on fd / semaphores]
  dead{Read 0 / write error / connect fail?}
  scrub[Stop threads, reset parser, flush FIFOs]
  wait[Backoff 0 then 1-5 s]
  off{Still enabled?}

  start --> dial
  dial -->|ok| up
  dial -->|fail| wait
  up --> dead
  dead -->|yes| scrub
  scrub --> off
  off -->|yes| wait
  wait --> dial
  off -->|no| stop[Stay down]
```

Listener binds first. Outgoing dials immediately. Incoming waits for Moxa. SCOM has no TCP session id to restore.

---

## Code layer

Package: `scomproxy/` (`parser.py`, `frame.py`, `connection.py`, `manager.py`, `config.py`). Tests in `tests/`.

Mux wait is `mux_in: asyncio.Queue` of `(Connection, frame)` — receive `put`s, mux `get`s. Transmit is `asyncio.Queue`; the write task `get`s (sleeps when empty). Incoming occupancy: after `drain()`, `wait_for` occupancy semaphore 5 s (signalled when incoming parse emits a frame).

Production **outgoing dial** (HA, Studer cloud, `outgoing.json`, HTTP upsert) is **not** in this slice. Test DTE ports are accept, not dial. Second accept on 4002 **replaces** the UART session.

pystuderxcom `_parse_package` skips to `0xAA` then `assert`s; we do not use that. HA gotchas: [docs/protocol/README.md](docs/protocol/README.md). SOC control stays Off.
