# SCOM protocol

Official Studer Innotec serial protocol (SCOM / Xcom-232i):

- [Technical specification - Xtender serial protocol - V1.6.32.pdf](Technical%20specification%20-%20Xtender%20serial%20protocol%20-%20V1.6.32.pdf)

Optional reference only if something in the spec is unclear (do not copy its parser):

- https://github.com/ankohanse/hass-studer-xcom
- Library it calls: https://github.com/ankohanse/pystuderxcom (`protocol.py`, `_parse_package` in `api_base_async.py`)
- HA thread for that integration (this is the more correct one): https://community.home-assistant.io/t/studer-innotec-custom-integration/769907
- Earlier portal REST path (same author, not the LAN integration): https://community.home-assistant.io/t/read-studer-parameters-via-xcom-lan-and-rest-sensor/597933
- Our GitHub issue: https://github.com/ankohanse/hass-studer-xcom/issues/57
- Our HA comment on that thread: https://community.home-assistant.io/t/studer-innotec-custom-integration/769907/2

This is a **mux relay**. It is not a Studer interpreter, not a filter, not a firewall.

We **do not drop frames.** Every checksum-valid SCOM frame is forwarded. GUID, flags, READ, WRITE, MultiInfo, errors, unknown object types — all of them. We do not interpret `frame_flags`. We do not interpret service ids. We do not swallow a frame because HA or the cloud might not like it.

Residual parse “drop 1 byte” is **not** dropping a frame. That is sliding one garbage byte to find the next SOF on a dirty stream. Bytes that are not a valid frame are not a message. Once it is a valid frame, it goes through. Each Connection logs `drop header:` with the reason (`not SOF`, `header checksum`, `data checksum`, idle incomplete) and the connection name.

This folder’s job is the **frame**, not the object numbers. Image layout and config are in the same file below (Architecture and config). The image overview is [scomproxy/README.md](../../README.md).

---

## Why this is the protocol

SCOM is a byte stream. TCP, the Moxa, and RS-232 do not keep frame edges. One `recv` can be half a frame, one frame, or several frames stuck together. Payload bytes can be `0xAA`. Two sessions writing the same UART interleave bytes and destroy frames.

So: **every session has its own receive buffer**. Append only that session’s bytes. Never mix clients. Never treat a socket read as one message. Parse until the buffer has a **validated full frame**, then consume exactly that many bytes.

Packet assembly and emit follow the residual loop below, not hass-studer-xcom. That repo is a lookup if we need to see how someone else framed a field. Their `_parse_package` asserts and dies; we do not use that.

---

## Frame (from the spec)

Little-endian. Checksum does **not** include the start byte.

| Field | Size | Notes |
| --- | --- | --- |
| `start_byte` | 1 | Always `0xAA` (SOF) |
| `frame_flags` | 1 | One byte in the header. We do **not** interpret it. Xcom may set bits on replies. Leave it. |
| `src_addr` | 4 | |
| `dst_addr` | 4 | |
| `data_length` | 2 | `N` = payload bytes |
| `header_checksum` | 2 | Over **flags … data_length** only |
| `frame_data` | `N` | `N` is uint16. No extra mux cap. Live UX used `N=1034`. |
| `data_checksum` | 2 | Over `frame_data` only |

Header on the wire before payload: **14 bytes** (`1 + 11 + 2`). Full frame size: `14 + N + 2`.

`data_length` is a 16-bit field, so a broken header can claim **N = 65535**. That is the 64K stall. **Never wait for `N` until the header checksum matches.** A checksum failure means this `0xAA` is not a header: drop one byte and slide. You do not wait for a payload that will never arrive. After a matching header checksum, wait for `14 + N + 2`. `N` may be any uint16 value.

Checksum (header and data, same algorithm):

- `A = 0xFF`, `B = 0x00`
- for each byte: `A = (A + byte) mod 256`, then `B = (B + A) mod 256`
- stored as `A` then `B`

Xcom-232i may take up to **2 s** to answer. No answer on a bad header or data checksum; it just waits for another request.

---

## Residual parse (the idea)

This is the important loop. It is right in principle: **scan SOF → try a frame → if that candidate is junk, drop one byte and try again. If it is only incomplete, wait. Never flush the buffer.**

Each TCP (or serial) session:

1. Append newly received bytes to **this instance’s** buffer. The receiver is a class: one connection assigned to it, one buffer, one `last_rx`. It does not know about other sessions. Later we instantiate it once per link (Moxa, Studer cloud, HA, …).
2. While the buffer is not empty:
   1. If the first byte is not `0xAA`, drop **one** byte and continue. (Skipping a run of non-`AA` is the same idea, done in one go.)
   2. First byte is `0xAA`. If fewer than **14** bytes, **stop parsing this session**. Keep the prefix. Do not drop. Do not sleep. The receive loop will append more bytes when they arrive.
   3. **Header checksum first (hard gate).** Over bytes `[1:12]` (the 11 bytes after SOF). Compare to bytes `[12:14]`. Do not read `N` as a wait size until this matches.
   4. If header checksum fails: this `AA` is not a header. Drop **one** byte (`the AA`), keep the rest, go to 2.1. It is also how a payload `0xAA` is survived. **Do not test `frame_flags`.** We do not interpret flags, service ids, object types, or any other payload meaning. Checksums only.
   5. Header checksum passed. Need `14 + N + 2` bytes. If the buffer is shorter, **stop parsing this session**. Keep the candidate. Do not drop. Do not sleep. Payload wait is only allowed **after** the header checksum passed.
   6. Full candidate present. Check data checksum over the `N` payload bytes vs the last two.
   7. Data checksum OK: **consume the whole frame** (`14+N+2`). That is one SCOM message. Loop on whatever is left in the buffer (another frame may already be there).
   8. Data checksum fail: treat as a false SOF. Drop **one** byte, keep the rest, go to 2.1.

Receive is a **separate wait** (socket readable, cooperative task — not a polling thread). Each session stores `last_rx` when a byte is appended. Parse never blocks on a timer. If a candidate is incomplete and `now - last_rx` exceeds the idle interval (example: 210 s), treat that as invalid: drop one byte, keep the rest, parse again. The spec’s 2 s figure is the Xcom-232i **reply** window on the UART, not a CPU sleep in the parser. FIFO wait uses semaphores; see [scomproxy/README.md](../../README.md).

```mermaid
flowchart TD
  recv[Append bytes to this session buffer]
  recv --> loop{Buffer empty?}
  loop -->|yes| yieldParse[Yield - receive loop appends, no sleep]
  yieldParse --> recv
  loop -->|no| sof{First byte 0xAA?}
  sof -->|no| drop1[Drop 1 byte]
  drop1 --> loop
  sof -->|yes| haveHdr{At least 14 bytes for header plus header checksum?}
  haveHdr -->|no| idleHdr{last_rx older than idle?}
  idleHdr -->|yes| drop1
  idleHdr -->|no| yieldHdr[Yield - header incomplete, do not use N]
  yieldHdr --> recv
  haveHdr -->|yes| hdrCsum{Header checksum matches?}
  hdrCsum -->|no| drop1
  hdrCsum -->|yes| haveAll{Buffer has 14 plus N plus 2?}
  haveAll -->|no| idlePay{last_rx older than idle?}
  idlePay -->|yes| drop1
  idlePay -->|no| yieldPay[Yield - payload short, N trusted only after checksum]
  yieldPay --> recv
  haveAll -->|yes| dataOk{Data checksum OK?}
  dataOk -->|no| drop1
  dataOk -->|yes| emit[Consume 14 plus N plus 2 as one frame]
  emit --> loop
```

---

## Parser in code

This is the first code to write. No sockets. No mux. One class, one buffer, tests on byte strings.

pystuderxcom `_parse_package` (do **not** copy): skip bytes until `0xAA`, then `read` header+payload using `N` from the header, then `assert` both checksums. A bad checksum **kills the session**. A lying `N` **waits for a huge payload**. Jumping to the next `0xAA` in the buffer is also forbidden here: on failure drop **only the first byte**, then scan again.

### Class shape

`ResidualParser` (name whatever; one **instance per Connection**, never shared):

- `buffer`: byte array, initially empty.
- `last_rx`: timestamp of the last append, or unset.
- `idle`: incomplete-candidate timeout (example **210 s**). Not the spec 2 s reply window.
- `feed(chunk: bytes) -> list[bytes]`: append `chunk`, set `last_rx` if `chunk` was non-empty, run the loop, return zero or more **complete raw frames** (`14+N+2` each).
- `reset()`: clear `buffer` and `last_rx`. Connection calls this on every new socket.

**Affinity:** only that Connection’s **receive task** calls `feed` / `reset`. The mux never touches the buffer. Two tasks in `feed` on the same instance is a bug.

`feed` **must not `sleep`**. Incomplete header or payload: return the frames found so far (often none) and leave the prefix in `buffer`. The receive task waits on socket readable, not the parser.

Idle drop: if the buffer is a candidate (starts with `0xAA`, short of 14 or short of `14+N+2` after a good header) and `now - last_rx > idle`, treat as failure: drop 1, continue the loop. Check this at the start of `feed` and/or when the receive task wakes on a recv timeout with `chunk` empty — still no `sleep` inside parse.

### Offsets (little-endian)

| Offset | Field |
| --- | --- |
| 0 | `start_byte` `0xAA` |
| 1 | `frame_flags` (copy, do not test) |
| 2..5 | `src_addr` uint32 LE |
| 6..9 | `dst_addr` uint32 LE |
| 10..11 | `data_length` `N` uint16 LE |
| 12..13 | header checksum |
| 14 .. 14+N-1 | payload |
| 14+N .. 14+N+1 | data checksum |

Header checksum covers **bytes `[1:12]`** (11 bytes: flags through `N`). Data checksum covers **bytes `[14:14+N]`**. Neither includes `0xAA`.

```
A = 0xFF
B = 0x00
for each byte in the covered range:
    A = (A + byte) mod 256
    B = (B + A) mod 256
stored as A then B
```

Never use `N` as a wait size until header checksum matches. After that, `N` may be any uint16, including 1034 and 4096.

### Loop (same as the mermaid; this is the implementation)

After each append:

1. If buffer empty → return emitted list.
2. If `buffer[0] != 0xAA` → delete index 0, goto 1. (A run of non-`AA` may be deleted in one go; that is the same rule.)
3. If `len < 14` → if idle expired, drop 1 and goto 1; else **return** (keep prefix).
4. Compute header checksum on `[1:12]`. Compare to `[12:14]`. Fail → drop 1, goto 1.
5. `N = uint16_le(buffer[10:12])`.
6. `need = 14 + N + 2`. If `len < need` → if idle expired, drop 1, goto 1; else **return**.
7. Data checksum on `[14:14+N]` vs last two bytes. Fail → drop 1, goto 1.
8. Success: take `buffer[0:need]` as one frame, delete those bytes, append to the return list, goto 1 (another frame may already be in the buffer).

Emit is the **only** path that advances by `14+N+2`. Every failure path advances by **1**.

The parser returns frames to the Connection. The Connection enqueues them on `received` and `V`s `mux_sem`. It does not send them. Mux and write tasks (semaphores, not polling threads) are [scomproxy/README.md](../../README.md).

---

## Decided

1. **Header checksum is mandatory before any wait on `N`.** After SOF, wait only for the 14-byte header. Then header checksum must match. Fail → drop 1, do not wait for payload. Data checksum is second, after `14 + N + 2` is in the buffer. A 16-bit `data_length` on a broken header must never become a 64K stall. After the header checksum matches, `N` may be any uint16 value.
2. **Incomplete is not invalid.** Missing bytes → keep the prefix and yield. Bad checksum → drop 1. Do not flush because “not a full frame yet”.
3. **Wait is not `sleep` and not a blocking 2 s parse.** A receive loop appends bytes and stamps `last_rx`. Parse runs on what is in the buffer, then yields. If a candidate is still incomplete and no byte has arrived for the idle interval (example 210 s), drop 1. Spec 2 s is the device reply window, not CPU block time.
4. **After a good frame, consume the whole frame.** Drop-1 is failure-only. Success advances by `14+N+2`, then parse leftovers immediately if another frame is already in the buffer.
5. **One receiver class, one instance per connection.** The class only knows the socket assigned to it: buffer, `last_rx`, residual parse, emit complete frames. Instantiate separately for Moxa, for Studer, for HA. **Only that Connection’s receive task calls `feed`.** A later layer serialises frames onto the UART so clients never interleave bytes. The class itself does not multiplex. See *Parser in code* above.
6. **Mux relay. We do not drop frames.** SOF + header checksum + data checksum → emit and forward. No service-id, object-type, GUID, or **frame_flags** filter. We do not interpret flags. We do not decode meaning. `frame_flags` is copied as a byte. Non-zero on a reply is still a valid frame. Sliding one byte to resync is not dropping a frame.
7. **hass-studer-xcom is optional reference only.** Packet assembly and emit follow *this* residual parse. Do not copy their `_parse_package` (skip to `0xAA`, then assert). Open that repo only if we need to understand a field or fetch behaviour.
8. **On failure, drop the first byte of the buffer, then scan again.** Do not search the rest of the buffer for the next `0xAA` and jump there. Slower, stable.
9. **This parser is not RS-232.** It is bytes on a TCP (or other) stream: SOF and checksums. The serial fact that matters is: **one reader and one writer on that connection** — one receive task and one write task for the instance’s socket, so writes cannot interleave on the same link. The writer **`P`s a semaphore** then drains one FIFO frame and `send`s it to completion (loop on short writes) before the next `P`. It does not poll an empty queue. Parity/8E1 is the adapter’s problem, not the receiver class. Mux rules: [scomproxy/README.md](../../README.md).
10. **Optional src patch on a client connection (not in the receiver class).** Empty = send the frame as-is. A number (example `10` on HA) = toward Studer, set `src` to that number and recompute the **header** checksum; on the matching reply, if `dst` equals that number, set `dst` to `1` and recompute the header checksum. Payload and data checksum stay the same (addresses are not in the data checksum). Cloud keeps an empty patch and stays `src=1`. Patching `src`/`dst` is rewrite for routing, not a drop.
11. **This process is a mux relay server.** One UART, many DTEs. Serialise complete frames on the Moxa. Relay every valid frame. Do not filter. Do not interpret.

---

## Fetching data (why the HA component still matters)

hass-studer-xcom polls by sending SCOM requests and waiting for matching responses. Notes that apply to the proxy:

- Keep the set of infos/params small so a cycle stays short (they watch “Finished fetching … in N seconds” and want it well under 20 s).
- First fetch after connect is slower than the ones after.
- Writes go to RAM; a readback from flash can still show the old value. That is application behaviour, not framing.
- The device may take up to 2 s per response. Incoming occupancy (one UART exchange at a time) lives in [scomproxy/README.md](../../README.md): after a full frame is written to the Moxa, do not write the next queued frame until this parser has emitted one complete frame on that same Connection, or occupancy timeout elapses (`SCOMPROXY_OCCUPANCY_S`, 5 s). Residual parse is how you know the exchange is done: a **full, checksum-valid** frame, not “some bytes arrived”. Do not match `object_type` to decide occupancy.

If this loop is wrong, every later routing idea is wrong. Get residual parse right before anything else. The mux, FIFOs, single writer, and reconnect are the other README.

---

## Architecture and config

**Mux relay server.** Docker image next to Home Assistant. This slice: listen **4002** (UART/Moxa stand-in) and local test DTE ports **4010** (src 1) and **4011** (`src_override` 10). Test clients **connect in**. We do **not** dial HA or the portal yet. HA stays on **4001**. UART write is serialised: one complete SCOM frame at a time on the incoming session.

```mermaid
flowchart LR
  moxa[local or Moxa to 4002]
  proxy[scomproxy]
  dteA[test DTE 4010 src 1]
  dteB[test DTE 4011 src 10]

  moxa -->|TCP client| proxy
  dteA -->|TCP client| proxy
  dteB -->|TCP client src_override 10| proxy
```

### Static seed (compose / image default)

```yaml
listener:
  bind: 0.0.0.0
  port: 4002   # incoming; publish host 4002. HA remains 4001.

test_dte:
  - { port: 4010, source_id: 1 }
  - { port: 4011, source_id: 10, src_override: 10 }
```

### Live outgoing list (persisted, like WhatsApp callbacks)

WhatsApp keeps extra webhooks in `data/webhook-callbacks.json` on a volume: `id`, upsert, remove, `enabled`, survive restart. Env slots stay fixed.

Same idea: bind-mount `./scomproxy-data` → `/data`. Runtime source of truth: `/data/outgoing.json`

```json
{
  "outgoing": [
    {
      "id": "studer-cloud",
      "name": "Studer portal",
      "host": "portal.studer-innotec.com",
      "port": 4001,
      "src_override": null,
      "enabled": true
    },
    {
      "id": "ha-xcom",
      "name": "Home Assistant",
      "host": "homeassistant",
      "port": 4001,
      "src_override": 10,
      "enabled": true
    }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `id` | Stable key for upsert/remove. |
| `host` | DNS or IP we connect to as TCP client. |
| `port` | Remote listen port (HA studer_xcom server mode, Studer cloud, …). |
| `src_override` | `null` / omit = send frames as-is. Number (example `10`) = set `src` on the way to Moxa, restore `dst` to `1` on the way back; recompute header checksum only. |
| `enabled` | Pause without deleting. |

Add/remove/enable without restart. Write the JSON, apply in process, same file after reboot. Do not require a container bounce.

`host` for Studer cloud is a placeholder until we copy the real Moxa destination.

Runtime API (same job as WhatsApp MCP): list outgoing; upsert by `id`; set `enabled`; remove by `id`. Listener is not in that list.

This slice publishes proxy **4002 / 4010 / 4011**. HA studer_xcom **keeps listening on 4001** (entity ids `studer_4001_*`). Do not change HA’s listen port. Do not point the Moxa at 4002 until cutover. Production outgoing.json (dial HA/cloud) is deferred.

---

## HA / house gotchas (do not forget while implementing)

From this repo’s `studer_xcom` (pystuderxcom 3.7.0), compose, and live Studer path. Architecture constraints. **Not** an invitation to copy HA’s parser or to decode SCOM meaning.

1. **HA is a TCP server.** `AsyncXcomApiTcp(SERVER, listen_port=4001)`. It waits for one inbound connection (it thinks that is the Moxa). The proxy **connects out** to HA and must stay connected. If that socket drops, HA hits `ConfigEntryNotReady` / the integration stops until something connects again. HA does not dial us.

2. **Do not change HA’s listen port.** Entity ids are `studer_{listen_port}_xt1_1297`. This house is full of `studer_4001_*`. Keep HA on `:4001` (still published on the HA container). Proxy incoming is **4002**.

3. **HA `src` is hardcoded `1`.** Same as Studer cloud. HA has no source-address setting. The HA outgoing row **must** use `src_override: 10` (or we cannot tell replies apart).

4. **HA matches replies by payload fields, not by address.** It waits for `service_id` + `object_id` + `property_id`, timeout **3 s**, **3 retries**. A cloud frame on the HA socket can be skipped or look like a match. Cloud and HA stay on **separate TCP sessions**. Do not fan the UART byte stream onto both sockets.

5. **Poll is heavy.** Default **30 s**. Default number list is huge. HA already chunks MultiInfo in groups of **12** or the Xcom window returns empty. Cloud plus that will stack on the UART. One complete frame at a time. Likely also **one outstanding request** on the Moxa (or handle `SCOM_ERROR_GATEWAY_BUSY`). That is serialisation, not payload decoding.

6. **Nightly portal datalog / concurrent file access.** Spec V1.6.32 §4.8 / `0x002E`: one file-transfer slot on dst 501. We have **not** shown that other object types during a download break the device. Mux does not interpret `object_type`. Future: may **block concurrent file access** (second `0x0101` to 501). HA’s 23:59–01:00 quiet is still HA’s precaution, not a mux filter.

7. **Discovery GUID (`object_type = 4`) can lock the Xcom-232i** until a power cycle. pystuderxcom still sends `request_guid` to dst 501 on setup. That is an HA/hardware landmine. **We still relay it.** We do not drop GUID frames. We do not special-case object types.

8. **`frame_flags` — we are not interpreting them. We are not dropping them.** Xcom may set bits on replies. We copy the header as bytes. We do **not** read flag meaning. We do **not** drop a frame because flags are non-zero. We do **not** implement a flag state machine.

9. **Writes are RAM** (`property_id` unsaved `0x0D`). HA already does that. Flash readback can look stale. Not a proxy bug. Do not rewrite property ids.

10. **Live house path is still cloud REST.** `studer_xcom` / Moxa is disabled; `studer_cloud.yaml` is what automations use. Turning Xcom on is a cutover. SOC control stays Off.

11. **Docker Desktop: no host network.** Proxy incoming = published **4002**. Test DTEs **4010/4011**. HA **4001** stays on HA. Do not steal 4001 from HA in this slice.

12. **HA `start()` waits ~30 s for the first connection.** Bring the proxy’s HA outgoing up with HA, and reconnect if HA reloads.
