"""
Bu scripti client makinesinde çalıştır:
  docker run --rm --network sf-client-package_default python:3.12-slim \
    bash -c "pip install simpledali pymseed -q && python debug_datalink.py"

Ringserver'a bağlanıp ilk 5 paketin ham hex'ini yazdırır.
"""
import asyncio
import simpledali
from simpledali.dalipacket import DaliPacket

HOST = "ringserver"
PORT = 18000

async def main():
    async with simpledali.SocketDataLink(HOST, PORT, verbose=True) as dali:
        print("=== ID ===")
        resp = await dali.id("debugclient", "debug", 0, "python")
        print(f"ID response: {resp}")

        print("=== MATCH ===")
        resp = await dali.match("")  # tüm streamler
        print(f"MATCH response: {resp}")

        print("=== POSITION LATEST ===")
        resp = await dali.positionLatest()
        print(f"POSITION response: {resp}")

        print("=== STREAMING (5 paket) ===")
        count = 0
        async for msg in dali.stream():
            if isinstance(msg, DaliPacket):
                print(f"Paket #{count+1}: streamId={msg.streamId} packetId={msg.packetId} dataLen={len(msg.data)}")
                print(f"  İlk 16 byte hex: {msg.data[:16].hex()}")
                count += 1
                if count >= 5:
                    break

asyncio.run(main())