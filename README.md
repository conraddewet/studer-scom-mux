# studer-scom-mux

Python package: **`scomproxy`**.

> **Attention.** Nightly **file / report / CSV transfer** from the Xcom-232i to **Studer cloud** (`0x0101` on dst 501, datalog pull) has **not** been tested through this mux. That path is new work relative to request/response parameter traffic. Confirmation that a long portal download coexists with other masters on the UART **remains pending**. Do not treat production datalog as verified.

## Introduction

Studer Xtender systems expose SCOM on a **single** UART behind an Xcom-232i. A Moxa NPort (or similar) turns that UART into TCP. The factory pattern is to give the Moxa **two outbound TCP client destinations**: Studer cloud (`xcom.studer-innotec.com:83`) and a local master such as Home Assistant.

Those two TCP sessions both believe they own the serial port. They do not. Bytes from both sockets are written onto **one** RS-232 stream. When requests overlap, TCP delivers an **interleaved** byte mix. SCOM frames are length-prefixed with a start-of-frame `0xAA`. A second SOF in the middle of another header destroys checksums. The gateway goes silent or answers garbage.

```mermaid
flowchart LR
  subgraph masters [Two TCP masters]
    Cloud["Studer cloud"]
    HA["Home Assistant"]
  end

  subgraph moxa [Moxa TCP Client]
    Dest1["Dest 1 outbound"]
    Dest2["Dest 2 outbound"]
  end

  UART["One UART to Xcom-232i"]

  Cloud --> Dest1
  HA --> Dest2
  Dest1 -->|"bytes at the same time"| UART
  Dest2 -->|"bytes at the same time"| UART
```

```mermaid
sequenceDiagram
  participant Cloud
  participant HA
  participant UART as UART_Xcom
  Cloud->>UART: AA hdrA payloadA
  HA->>UART: AA hdrB
  Note over UART: Interleaved bytes: AA hdrA AA hdrB ...
  Note over UART: Frames corrupt. Checksums fail.
```

**studer-scom-mux** sits on that TCP path instead of letting both masters hit the Moxa. It accepts the Moxa as **one incoming** session, dials each master as an **outgoing** session, reassembles **complete SCOM frames**, and puts **one frame at a time** on the UART. It is a packet mux, not a byte splice (`socat` / naive `ser2net` fan-out). It does not interpret `object_type`, `service_id`, or payload flags. File-transfer frames are still frames; they use the same FIFOs. See the attention note above: that does not mean datalog is proven.

```mermaid
flowchart LR
  Cloud["Studer cloud"]
  HA["Home Assistant"]
  Mux["scomproxy mux"]
  Moxa["Moxa incoming"]
  UART["UART Xcom-232i"]

  Cloud <-->|"TCP out, src 1"| Mux
  HA <-->|"TCP out, src override 10"| Mux
  Mux <-->|"one TCP"| Moxa
  Moxa <--> UART
```

Protocol bytes, residual parse, and checksums: [docs/protocol/README.md](docs/protocol/README.md). Do not copy pystuderxcom `_parse_package`.

## Source override (`src` / `dst`)

Every SCOM header names **who is speaking** and **which device is addressed**:

| Field | Meaning |
| --- | --- |
| `src_addr` | The talking DTE (master). Studer cloud uses **1**. |
| `dst_addr` | The Xcom / Xtender object being asked (often 101 / 501 / …). |

Xcom copies the request **`src` into the reply `dst`**. That is how a reply finds its master. If two masters both send `src = 1`, every reply comes back `dst = 1`. The mux cannot tell cloud from Home Assistant.

[hass-studer-xcom](https://github.com/ankohanse/hass-studer-xcom) hardcodes source **1**, same as the portal, and has no source-address setting. On the way **to** the UART, the mux therefore **overrides** the non-cloud master’s `src` from 1 to a free number. Home Assistant is **10** in the usual layout (`SCOMPROXY_DTE2_SRC_OVERRIDE=10`). Cloud is left at **1**. After the rewrite, only the header checksum is recomputed.

When the reply returns, `dst` is 1 (cloud) or 10 (hass-studer-xcom). The mux splits on that field, then patches HA’s `dst` **10 → 1** so the integration sees the address it would have seen without a proxy. Lookup first, patch second — patch-then-lookup would send HA replies to the cloud.

```mermaid
sequenceDiagram
  participant HA as hass_studer_xcom
  participant Mux as scomproxy
  participant Xcom as Xcom_232i
  HA->>Mux: src 1 dst 501
  Mux->>Xcom: src 10 dst 501
  Xcom->>Mux: src 501 dst 10
  Mux->>HA: src 501 dst 1
```

## Timeouts and the 240-byte note

Studer documents about **2 s** as the UART reply window for a normal request. This mux holds occupancy until a complete frame arrives, or **5 s** (`SCOMPROXY_OCCUPANCY_S`) — that wait is **raised above** the documented 2 s so a late reply is not overlapped by the next send. It is a timed semaphore, not a blind sleep.

The protocol text also talks about a **240-byte** payload cap. That cap does **not** apply to:

- **File / report / CSV transfer** (`0x0101` on dst 501)
- **Live portal UX** when you take over the device on Studer cloud (interactive control, not a short parameter get)

Those transfers are larger and longer. They still go through the same frame FIFOs. They are **not** proven through this mux yet — see the attention note at the top.

## What the mux does

1. **Reassemble** a complete PDU on each TCP session (residual parser).
2. **Queue** those PDUs toward the shared link (priority among outgoing clients; cloud is typically level 0, Home Assistant level 1).
3. **Transmit** with one writer on the UART: the entire PDU, then the next. Never two overlapping `send`s.
4. **Wait occupancy** after each UART send (complete reply or 5 s).
5. **Demultiplex** replies by SCOM `dst` after source override as above.

It is not an SCOM interpreter, not a filter, and **not a firewall**. Checksum-valid frames are forwarded, including writes and GUID discovery. Concurrent file-access locking (second `0x0101` to 501 while a transfer is open) is **not** implemented.

## Network map

The Moxa is a **TCP client**. It connects **in** to this package on **4002**. The mux does **not** dial the Moxa. It **dials out** to Studer cloud (**port 83**) and to native **hass-studer-xcom** (**port 4001** on the Home Assistant host). Point the NPort destination at the mux, not at cloud and HA together.

```mermaid
flowchart LR
  subgraph serial [Serial]
    Xcom["Xcom-232i"]
  end

  subgraph nport [Moxa NPort TCP Client]
    Moxa["one UART session"]
  end

  subgraph pkg [studer-scom-mux :4002]
    Listen["listen incoming 4002"]
    DialCloud["dial out"]
    DialHA["dial out"]
  end

  subgraph peers [Masters]
    Cloud["Studer cloud :83"]
    Native["hass-studer-xcom :4001"]
  end

  Xcom <--> Moxa
  Moxa -->|"connect in TCP"| Listen
  DialCloud -->|"TCP client"| Cloud
  DialHA -->|"TCP client"| Native
  Listen --- DialCloud
  Listen --- DialHA
```

| Hop | Direction | Port | Role |
| --- | --- | --- | --- |
| Moxa → mux | inbound | **4002** | Only UART TCP session. NPort dest = this container. |
| Mux → Studer cloud | outbound | **83** | `xcom.studer-innotec.com`, SCOM src **1**, no override. |
| Mux → hass-studer-xcom | outbound | **4001** | Native HA `AsyncXcomApiTcp` server. Src override **10**. |

Outgoing dials run only while incoming (Moxa) is up.

## Docker compose

Example next to Home Assistant. Publish **4002** for the Moxa. Do not publish 4001 from this service; that port is hass-studer-xcom on the HA process. Occupancy **5** seconds. Rebuild of a live house mux is a separate step from this sample.

**Moxa NPort: TCP Client, one destination only.** Operation mode **TCP Client** (typically Startup/None). **One** remote host/port: the machine (or Docker host) where this compose publishes **4002**. Do **not** leave Studer cloud `:83` or Home Assistant `:4001` as extra NPort destinations. Those two masters are dialed **by the mux**. Two NPort destinations is the interleaved-UART failure this package exists to stop.

The Moxa initiates that TCP session. Incoming **4002** has **no authentication**; a second TCP connect **replaces** the UART session. Keep 4002 on the LAN. **Do not port-forward 4002 to the internet.** On the PC or server that binds **4002**, allow **inbound TCP 4002** from the NPort only (Windows Firewall, `ufw`, `firewalld`, or whatever that OS uses). Outbound from the mux to `:83` and `:4001` is a separate hole.

`build: .` uses this repo’s [Dockerfile](Dockerfile). That image’s default command is `python -m scomproxy` (`scomproxy/__main__.py`). Compose does not need a `command:` line unless you override it. Hosts and ports come from `SCOMPROXY_*` env (see `scomproxy/config.py`).

```yaml
services:
  scomproxy:
    build: .
    command: ["python", "-m", "scomproxy"]
    container_name: scomproxy
    restart: unless-stopped
    extra_hosts:
      - "host.docker.internal:host-gateway"
    ports:
      - "4002:4002"
    environment:
      SCOMPROXY_INCOMING_PORT: "4002"
      SCOMPROXY_DTE1_HOST: xcom.studer-innotec.com
      SCOMPROXY_DTE1_PORT: "83"
      SCOMPROXY_DTE1_SOURCE: "1"
      SCOMPROXY_DTE1_PRIORITY: "0"
      SCOMPROXY_DTE2_HOST: host.docker.internal
      SCOMPROXY_DTE2_PORT: "4001"
      SCOMPROXY_DTE2_SOURCE: "10"
      SCOMPROXY_DTE2_SRC_OVERRIDE: "10"
      SCOMPROXY_DTE2_PRIORITY: "1"
      SCOMPROXY_OCCUPANCY_S: "5"
```

`DTE1` is Studer cloud. `DTE2` is native hass-studer-xcom. If HA runs in another container on the same Compose file, set `SCOMPROXY_DTE2_HOST` to that service name instead of `host.docker.internal`. Config is **env only**; this image does not read a `/data` volume.

## Tests (not production)

This section is the **PC harness**. It never uses the live Moxa port **4002**. Live mux is the compose sample above.

Unit tests need no Docker. The load script talks to a **separate** container from `docker-compose.test.yml` (`scomproxy-test`). That image listens on **4010**. The PC pretends to be the Moxa (client → 4010) and the two masters (servers on **4011** / **4012**). The mux dials those.

```powershell
python -m unittest tests.test_parser tests.test_mux
docker compose -p scomproxy-test -f docker-compose.test.yml up -d --build
python -m tests.load_mux
python -m tests.load_mux --payload-bytes 4096
```

| Port | Role |
| --- | --- |
| 4010 | Test incoming only. PC Moxa mock connects in. Not 4002. |
| 4011 | PC DTE server, src 1. Mux dials out. |
| 4012 | PC DTE server, src override 10. Mux dials out. |

## Architecture

Each TCP session is a **Connection** (one parser, one receive task, one write task, FIFO `received` / `transmit`). Incoming never dials. Outgoing dials only while incoming is up. The mux task moves complete frames; it does not own sockets and does not parse payloads. After an address rewrite it recomputes the **header checksum only**.

Incoming presence gates outgoing: if the Moxa socket is down, masters must not keep a live TCP session. Occupancy timeout is not “Moxa missing.”

```mermaid
flowchart TB
  subgraph cloudConn [Outgoing cloud]
    cR[recv and parser]
    cTQ[transmit FIFO]
    cW[write task]
    cR --> cTQ
    cTQ --> cW
  end

  subgraph haConn [Outgoing Home Assistant]
    hR[recv and parser]
    hTQ[transmit FIFO]
    hW[write task]
    hR --> hTQ
    hTQ --> hW
  end

  subgraph inConn [Incoming Moxa]
    iR[recv and parser]
    iTQ[transmit FIFO]
    iW[UART write one frame then occupancy]
    iR --> iTQ
    iTQ --> iW
  end

  Mux[mux route complete frames]
  cR --> Mux
  hR --> Mux
  iR --> Mux
  Mux --> iTQ
  Mux --> cTQ
  Mux --> hTQ
```

Toward the Studer: apply `src_override` for hass-studer-xcom, then enqueue on the UART wait queue. Toward clients: route on **dst** before any rewrite; then restore HA `dst` 10 → 1.

Package: `scomproxy/` (`parser.py`, `frame.py`, `connection.py`, `manager.py`, `config.py`). Tests: `tests/`.

## Related

- [ankohanse/hass-studer-xcom](https://github.com/ankohanse/hass-studer-xcom)
- [HA thread](https://community.home-assistant.io/t/studer-innotec-custom-integration/769907)
- Mux-inside-the-integration discussion: [hass-studer-xcom#57](https://github.com/ankohanse/hass-studer-xcom/issues/57)

## License

Mux code and our docs: [MIT](LICENSE) (Copyright 2026 Conrad de Wet). The Studer protocol PDF under `docs/protocol/` remains **Studer Innotec** copyright; it is bundled as a reference, not as MIT-licensed software.
