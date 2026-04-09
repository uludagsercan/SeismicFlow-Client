"""
SeismicFlow DataLink → MQTT bridge
Ringserver'dan MiniSEED okur, MQTT'ya publish eder.
"""

import asyncio
import json
import logging
import os
import struct
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

import paho.mqtt.client as mqtt
import simpledali
from simpledali.dalipacket import DaliPacket
from pymseed import MS3Record

# ── Config ────────────────────────────────────────────────────────────
DATALINK_HOST     = os.environ["DATALINK_HOST"]
DATALINK_PORT     = int(os.environ.get("DATALINK_PORT", "18000"))
DATALINK_CLIENT_ID= os.environ.get("DATALINK_CLIENT_ID", "sf-client")

MQTT_URL          = os.environ["MQTT_URL"]           # mqtt://host:port
MQTT_DEVICE_ID    = os.environ["MQTT_DEVICE_ID"]
MQTT_DEVICE_PASS  = os.environ["MQTT_DEVICE_PASSWORD"]
MQTT_TENANT_ID    = os.environ["MQTT_TENANT_ID"]
MQTT_QOS          = int(os.environ.get("MQTT_QOS", "1"))

CHANNELS          = set(os.environ.get("MINISEED_CHANNELS", "BHZ,BHN,BHE").split(","))
LOG_LEVEL         = os.environ.get("LOG_LEVEL", "info").upper()
HEALTH_PORT       = int(os.environ.get("HEALTH_PORT", "3500"))

# ── Logging ───────────────────────────────────────────────────────────
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format='{"level":"%(levelname)s","time":%(mstime)s,"msg":"%(message)s"}',
)

class MsFormatter(logging.Formatter):
    def format(self, record):
        record.mstime = int(time.time() * 1000)
        return super().format(record)

for h in logging.root.handlers:
    h.setFormatter(MsFormatter(
        '{"level":"%(levelname)s","time":%(mstime)s,"pid":1,"msg":"%(message)s"}'
    ))

log = logging.getLogger("sf-client")

# ── Stats ─────────────────────────────────────────────────────────────
stats = {
    "packetsReceived": 0,
    "recordsParsed": 0,
    "messagesPublished": 0,
    "errors": 0,
    "lastPacketId": "0",
    "datalinkConnected": False,
    "mqttConnected": False,
}

# ── MQTT ──────────────────────────────────────────────────────────────
_url = MQTT_URL.replace("mqtt://", "").replace("mqtts://", "")
_host, _port = (_url.split(":") + ["1883"])[:2]
MQTT_HOST = _host
MQTT_PORT = int(_port)
MQTT_TOPIC = f"tenant/{MQTT_TENANT_ID}/devices/{MQTT_DEVICE_ID}/data"

mqttc = mqtt.Client(client_id=DATALINK_CLIENT_ID)
mqttc.username_pw_set(MQTT_DEVICE_ID, MQTT_DEVICE_PASS)

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        log.info(f"MQTT connected to {MQTT_HOST}:{MQTT_PORT}")
        stats["mqttConnected"] = True
    else:
        log.error(f"MQTT connect failed rc={rc}")

def on_disconnect(client, userdata, rc):
    stats["mqttConnected"] = False
    log.warning(f"MQTT disconnected rc={rc}")

mqttc.on_connect = on_connect
mqttc.on_disconnect = on_disconnect
mqttc.connect_async(MQTT_HOST, MQTT_PORT)
mqttc.loop_start()

# ── Health server ─────────────────────────────────────────────────────
class HealthHandler(BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def do_GET(self):
        if self.path == "/health":
            ok = stats["datalinkConnected"] and stats["mqttConnected"]
            code = 200 if ok else 503
            body = json.dumps({"status": "ok" if ok else "degraded"}).encode()
        elif self.path == "/stats":
            code = 200
            body = json.dumps(stats).encode()
        else:
            code, body = 404, b"not found"
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

Thread(target=lambda: HTTPServer(("", HEALTH_PORT), HealthHandler).serve_forever(),
       daemon=True).start()
log.info(f"Health server listening on :{HEALTH_PORT}")

# ── Channel detection ─────────────────────────────────────────────────
def channel_from_sid(sid: str) -> str | None:
    """
    FDSN:IU_KONO_00_B_H_Z/MSEED  → BHZ
    IU_KONO_00_BHZ/MSEED          → BHZ
    """
    base = sid.split("/")[0]
    parts = base.split("_")
    if len(parts) >= 5:  # FDSN format: NET_STA_LOC_B_C_O
        ch = parts[3] + parts[4] + parts[5] if len(parts) >= 6 else parts[3] + parts[4]
    else:  # classic: NET_STA_LOC_CHA
        ch = parts[-1]
    return ch if ch in CHANNELS else None

# ── Main DataLink loop ────────────────────────────────────────────────
async def main():
    log.info(f"SeismicFlow Client starting — {DATALINK_HOST}:{DATALINK_PORT} → {MQTT_HOST}:{MQTT_PORT}")

    while True:
        try:
            async with simpledali.SocketDataLink(DATALINK_HOST, DATALINK_PORT) as dali:
                resp = await dali.id(DATALINK_CLIENT_ID, "seismicflow", 0, "python")
                log.info(f"DataLink connected: {resp.message if hasattr(resp,'message') else resp}")
                stats["datalinkConnected"] = True

                await dali.match("")          # tüm streamler
                await dali.positionLatest()

                async for msg in dali.stream():
                    if not isinstance(msg, DaliPacket) or not msg.data:
                        continue

                    stats["packetsReceived"] += 1
                    stats["lastPacketId"] = str(msg.packetId)

                    try:
                        for msr in MS3Record.from_buffer(msg.data, unpack_data=True):
                            if msr.numsamples <= 0:
                                continue

                            stats["recordsParsed"] += 1
                            ch = channel_from_sid(msg.streamId)
                            if ch is None:
                                continue

                            samples = msr.np_datasamples.tolist()
                            t0_ms   = int(float(msr.starttime_seconds) * 1000)
                            sr      = float(msr.samprate)

                            payload = json.dumps({
                                "channel":     ch,
                                "timestampMs": t0_ms,
                                "sampleRate":  sr,
                                "samples":     samples,
                            })

                            mqttc.publish(MQTT_TOPIC, payload, qos=MQTT_QOS)
                            stats["messagesPublished"] += 1
                            log.debug(f"Published {ch} pkt={msg.packetId} n={len(samples)}")

                    except Exception as e:
                        stats["errors"] += 1
                        log.error(f"Parse error: {e}")

        except Exception as e:
            stats["datalinkConnected"] = False
            log.warning(f"DataLink disconnected: {e} — reconnecting in 5s")
            await asyncio.sleep(5)

asyncio.run(main())