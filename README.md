# SeismicFlow Client

SeedLink → ringserver → DataLink → MQTT bridge.  
This package runs on the **client machine** and connects to a SeismicFlow server.

```
[IRIS SeedLink]
      │  slink2dali
      ▼
  ringserver (DataLink :16000)
      │  sf-client (Python)
      ▼
mqtt://<SERVER_IP>:1883  →  SeismicFlow API
```

## Requirements

- Docker & Docker Compose (v2+)
- Network access to the SeismicFlow server (TCP 1883)

## Quick Start

```bash
# 1. Prepare environment variables
cp .env.example .env

# 2. Fill in the values in .env (see Configuration section below)

# 3. Start
docker compose up -d

# 4. Follow logs
docker compose logs -f sf-client

# 5. Health check
curl http://localhost:3500/health
```

## Configuration

The following variables are configured in the `.env` file:

| Variable | Description | Example |
|---|---|---|
| `SEISMICFLOW_SERVER_IP` | IP address of the SeismicFlow server | `192.168.1.100` |
| `MQTT_DEVICE_ID` | Device UUID (obtained from the server) | `214f71f4-...` |
| `MQTT_DEVICE_PASSWORD` | Device password (obtained from the server) | `22b874df...` |
| `MQTT_TENANT_ID` | Tenant UUID (obtained from the server) | `73df13fa-...` |
| `SLINK_SOURCE` | SeedLink server address | `rtserve.iris.washington.edu:18000` |
| `SLINK_STREAMS` | Station:channel filter | `IU_KONO:BHZ.D,IU_ANTO:BHZ.D` |
| `MINISEED_CHANNELS` | MiniSEED channel filter | `BHZ,BHN,BHE` |
| `LOG_LEVEL` | Log level | `info` |

> **Note:** Do not commit the `.env` file to git — it contains real credentials.

## Services

| Service | Description | Port |
|---|---|---|
| `ringserver` | EarthScope ringserver, SeedLink + DataLink | 18000, 16000 |
| `slink2dali` | SeedLink → DataLink bridge | — |
| `sf-client` | DataLink → MQTT publisher | 3500 (health) |

## Health API

```
GET http://localhost:3500/health  →  200 OK / 503 degraded
GET http://localhost:3500/stats   →  detailed counters
```

**`/health` response example:**

```json
{
  "status": "ok"
}
```

**`/stats` response example:**

```json
{
  "status": "ok",
  "packetsReceived": 412,
  "recordsParsed": 412,
  "messagesPublished": 412,
  "errors": 0,
  "lastPacketId": "1893",
  "datalinkConnected": true,
  "mqttConnected": true
}
```

## MQTT Message Format

`sf-client` publishes to the following topic for each MiniSEED record:

```
tenant/<MQTT_TENANT_ID>/devices/<MQTT_DEVICE_ID>/data
```

**Payload:**

```json
{
  "channel":     "BHZ",
  "timestampMs": 1700000000000,
  "sampleRate":  40.0,
  "samples":     [12345, 12346, 12348, ...]
}
```

## Server-Side Requirements

The Mosquitto instance on the server must have port 1883 open externally:

```
TCP 1883  ←  client machine IP
```

## Directory Structure

```
.
├── docker-compose.yml        — service definitions
├── .env.example              — copy this → .env
├── .env                      — credentials (do not commit!)
├── client.py                 — DataLink → MQTT bridge (Python)
├── Dockerfile.sfclient       — sf-client image
├── Dockerfile.slink2dali     — slink2dali image
└── ring.conf                 — ringserver configuration
```

## Troubleshooting

**MQTT connection error:**  
Is `SEISMICFLOW_SERVER_IP` correct? Is TCP 1883 open on the server?

**Cannot connect to DataLink:**  
Verify the `ringserver` container is running with `docker compose ps`.

**No packets arriving:**  
Check `SLINK_STREAMS` and `MINISEED_CHANNELS` values. Follow logs with `docker compose logs -f slink2dali`.
