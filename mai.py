import asyncio
import struct
import uuid
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

app = FastAPI()


USER_UUID = uuid.UUID("5b402a34-83cf-428f-9efa-98631f79e771").bytes

class UDPProtocol(asyncio.DatagramProtocol):
    def __init__(self, websocket: WebSocket, version: int):
        self.websocket = websocket
        self.version = version
        self.header_sent = False
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        asyncio.create_task(self.send_to_ws(data))

    async def send_to_ws(self, data: bytes):
        try:
            framed_data = struct.pack("!H", len(data)) + data
            if not self.header_sent:
                framed_data = bytes([self.version, 0]) + framed_data
                self.header_sent = True
            await self.websocket.send_bytes(framed_data)
        except Exception:
            pass

@app.get("/")
async def home():
    return {"status": "online", "service": "web-api"}


@app.websocket("/api/v1/stream")
async def vless_ws_endpoint(websocket: WebSocket):
    await websocket.accept()
    writer = None
    udp_transport = None
    try:
        first_packet = await websocket.receive_bytes()
        if len(first_packet) < 24:
            await websocket.close()
            return

        version = first_packet[0]
        client_uuid = first_packet[1:17]

        if client_uuid != USER_UUID:
            await websocket.close()
            return

        addons_len = first_packet[17]
        offset = 18 + addons_len

        command = first_packet[offset]
        if command not in (1, 2):
            await websocket.close()
            return

        port = struct.unpack("!H", first_packet[offset+1:offset+3])[0]
        addr_type = first_packet[offset+3]
        offset += 4

        if addr_type == 1:
            host = ".".join(str(b) for b in first_packet[offset:offset+4])
            offset += 4
        elif addr_type == 2:
            domain_len = first_packet[offset]
            host = first_packet[offset+1:offset+1+domain_len].decode("utf-8")
            offset += 1 + domain_len
        elif addr_type == 3:
            host = ":".join(f"{first_packet[offset+i]:02x}{first_packet[offset+i+1]:02x}" for i in range(0, 16, 2))
            offset += 16
        else:
            await websocket.close()
            return

        initial_payload = first_packet[offset:]

        
        if command == 1:
            reader, writer = await asyncio.open_connection(host, port)
            await websocket.send_bytes(bytes([version, 0]))

            if initial_payload:
                writer.write(initial_payload)
                await writer.drain()

            async def ws_to_remote():
                try:
                    while True:
                        data = await websocket.receive_bytes()
                        writer.write(data)
                        await writer.drain()
                except Exception:
                    pass
                finally:
                    writer.close()

            async def remote_to_ws():
                try:
                    while True:
                        data = await reader.read(8192)
                        if not data:
                            break
                        await websocket.send_bytes(data)
                except Exception:
                    pass
                finally:
                    try:
                        await websocket.close()
                    except Exception:
                        pass

            await asyncio.gather(ws_to_remote(), remote_to_ws())


        elif command == 2:
            loop = asyncio.get_running_loop()
            protocol = UDPProtocol(websocket, version)
            udp_transport, _ = await loop.create_datagram_endpoint(
                lambda: protocol,
                remote_addr=(host, port)
            )

            buffer = bytearray(initial_payload)

            def process_udp_buffer():
                nonlocal buffer
                while len(buffer) >= 2:
                    pkt_len = struct.unpack("!H", buffer[:2])[0]
                    if len(buffer) < 2 + pkt_len:
                        break
                    udp_payload = bytes(buffer[2:2 + pkt_len])
                    buffer = buffer[2 + pkt_len:]
                    if udp_payload:
                        udp_transport.sendto(udp_payload)

            process_udp_buffer()

            while True:
                data = await websocket.receive_bytes()
                buffer.extend(data)
                process_udp_buffer()

    except WebSocketDisconnect:
        pass
    except Exception:
        try:
            await websocket.close()
        except Exception:
            pass
    finally:
        if writer:
            writer.close()
        if udp_transport:
            udp_transport.close()
