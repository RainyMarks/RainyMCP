# RainyMCP

A self-contained **Model Context Protocol (MCP)** server over SSE (Server-Sent Events) wrapping `tshark` (Wireshark CLI) for passive network packet analysis, TLS/SSL handshake inspection, IPSec/ISAKMP parsing, DNS analysis, and X.509 certificate auditing.

## Key Features

- **Spec-Compliant MCP over SSE**: Built with Starlette & Uvicorn using zero external MCP SDK dependencies; manages per-client SSE sessions with automatic timeout cleanup and non-blocking async tool execution.
- **23 Passive Traffic & Protocol Inspection Tools**: Covers packet statistics, field extraction, TCP/UDP stream reassembly, HTTP object extraction, DNS inspection, TLS/SSL handshakes, IPSec/ISAKMP exchanges, X.509 certificates, and RSA/ECC/SM2/SM3 cryptographic fields.
- **Defensive Analysis & Diagnostics**: Includes transport error analysis (retransmissions, lost segments, malformed packets), anomaly summaries, and IP conversation graphs for offline PCAPs and authorized local captures.
- **Configurable Output Controls**: Certificate/signature tools support `full_output` (default `false`) to inspect untruncated fields; stream reassembly tools support `max_lines` (default `2000`, `<=0` for unlimited).

## Architecture

```text
┌─────────────────┐     GET /sse       ┌──────────────────┐
│   MCP Client    │ ◄────────────────► │  SSE MCP Server  │
│ (IDE / Agent)   │                    │                  │
│                 │  POST /messages    │  - SessionMgr    │
│                 │ ─────────────────► │  - ToolRegistry  │
└─────────────────┘                    │  - RainyMCP      │
                                       └────────┬─────────┘
                                                │
                                                ▼
                                       ┌──────────────────┐
                                       │     tshark       │
                                       │  (Wireshark CLI) │
                                       └──────────────────┘
```

## Prerequisites

- Python 3.8+
- Wireshark / `tshark` available in `PATH` (or passed via `--tshark-path`)

## Installation & Quick Start

```bash
git clone https://github.com/RainyMarks/RainyMCP.git
cd RainyMCP
pip install -r requirements.txt
python rainy_mcp.py --host 127.0.0.1 --port 3000
```

Configure your MCP client (e.g., `mcp.json`):

```json
{
  "mcpServers": {
    "rainy": {
      "url": "http://127.0.0.1:3000/sse"
    }
  }
}
```

## Available Tools (23)

### Core Packet & Traffic Analysis (8)
| Tool | Description |
| --- | --- |
| `list_interfaces` | List available local network interfaces |
| `capture_live` | Live packet capture with BPF filter and packet/duration bounds (requires admin/root) |
| `analyze_pcap` | Parse offline `.pcap` / `.pcapng` files with display filters |
| `get_protocols` | List protocols supported by the local `tshark` build |
| `get_packet_statistics` | I/O, conversation, and endpoint statistics |
| `extract_fields` | Extract and aggregate specific Wireshark display fields |
| `analyze_protocols` | Inspect HTTP, TCP, DNS, and related protocol payloads |
| `analyze_errors` | Diagnose malformed packets, retransmissions, duplicate ACKs, and lost segments |

### TLS/SSL, IPSec & X.509 Inspection (8)
| Tool | Description |
| --- | --- |
| `analyze_tls_handshake` | Inspect TLS ClientHello/ServerHello randoms, extensions, and negotiated parameters |
| `extract_certificates` | Extract leaf and intermediate certificates from TLS handshakes |
| `get_cipher_suites` | Enumerate offered and selected TLS cipher suites |
| `analyze_ipsec` | Inspect ESP/AH IPSec packets |
| `analyze_isakmp` | Analyze IKE/ISAKMP negotiations, DH key exchange, and certificates |
| `parse_certificate` | Parse X.509 certificate metadata, serial numbers, public keys, and digest values (incl. SM3) |
| `extract_public_key` | Extract RSA, ECC, or SM2 public keys from certificates |
| `get_signature_value` | Inspect `ServerKeyExchange` and certificate signature values (incl. SM2) |

### Stream Reassembly & Anomaly Summaries (7)
| Tool | Description |
| --- | --- |
| `follow_tcp_stream` | Reassemble TCP streams |
| `follow_udp_stream` | Reassemble UDP streams |
| `extract_http_objects` | Extract transferred HTTP objects from captures |
| `analyze_dns_detail` | Deep inspection of DNS queries and responses |
| `detect_anomalies` | Flag port scans and suspicious traffic patterns in captures |
| `generate_traffic_summary` | Produce structured traffic overview reports |
| `get_conversation_graph` | Export IP conversation graph data |

## Example Analysis Workflows

- **TLS & Certificate Auditing**: Inspect handshake random values, offered/selected cipher suites, certificate chains, public keys, and signature parameters from a PCAP capture.
- **IPSec / IKE Inspection**: Trace ISAKMP negotiation packets, Diffie-Hellman key exchange payloads, and peer certificates.
- **DNS & Transport Diagnostics**: Analyze DNS query/response structure, reassemble TCP/UDP flows, and isolate retransmissions or malformed packets.

## HTTP Endpoints

| Endpoint | Method | Description |
| --- | --- | --- |
| `/` | `GET` | Server status page |
| `/status` | `GET` | Server status JSON/page |
| `/sse` | `GET` | MCP SSE stream (`text/event-stream`) |
| `/messages` | `POST` | JSON-RPC message receiver |

## Troubleshooting

- **Missing interfaces**: Live capture requires elevated privileges (Administrator on Windows or `root`/capture group on Linux).
- **`tshark` not found**: Pass `--tshark-path` explicitly (e.g., `python rainy_mcp.py --tshark-path "C:\Program Files\Wireshark\tshark.exe"`).

## Security & License

This server binds to `127.0.0.1` by default and is intended for passive analysis of authorized captures. See [SECURITY.md](SECURITY.md) for vulnerability reporting. Released under the MIT License.
