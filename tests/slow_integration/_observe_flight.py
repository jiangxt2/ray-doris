"""Count inbound Flight connections and TCP payload on a Ray worker without storing packets."""

from __future__ import annotations

import socket
import struct
import time
from pathlib import Path

# These addresses are assigned to the BE services in the slow Compose network.
BACKEND_ADDRESSES = ("10.253.0.3", "10.253.0.4", "10.253.0.5")
FLIGHT_PORT = 8050
ETHERNET_HEADER_SIZE = 14
IPV4_ETHERTYPE = 0x0800


def counter_path(worker: str) -> Path:
    return Path("/state") / f"{worker}-flight-traffic"


def flight_sample(frame: bytes) -> tuple[str, int, int] | None:
    ip = ETHERNET_HEADER_SIZE
    if len(frame) < ip + 40 or struct.unpack_from("!H", frame, 12)[0] != IPV4_ETHERTYPE:
        return None
    if frame[ip] >> 4 != 4 or frame[ip + 9] != socket.IPPROTO_TCP:
        return None
    if struct.unpack_from("!H", frame, ip + 6)[0] & 0x1FFF:
        return None
    ip_header_size = (frame[ip] & 0x0F) * 4
    tcp = ip + ip_header_size
    if len(frame) < tcp + 20 or ip_header_size < 20:
        return None
    address = socket.inet_ntoa(frame[ip + 12 : ip + 16])
    source_port = struct.unpack_from("!H", frame, tcp)[0]
    if address not in BACKEND_ADDRESSES or source_port != FLIGHT_PORT:
        return None
    tcp_header_size = (frame[tcp + 12] >> 4) * 4
    ip_size = struct.unpack_from("!H", frame, ip + 2)[0]
    payload_size = ip_size - ip_header_size - tcp_header_size
    if tcp_header_size < 20 or payload_size < 0:
        return None
    syn_ack = int(frame[tcp + 13] & 0x12 == 0x12)
    if not syn_ack and not payload_size:
        return None
    return address, syn_ack, payload_size


def observe(worker: str) -> None:
    path = counter_path(worker)
    pending = path.with_suffix(".tmp")
    totals = dict.fromkeys(BACKEND_ADDRESSES, (0, 0))

    def publish() -> None:
        pending.write_text(
            "".join(f"{connections} {payload}\n" for connections, payload in totals.values()),
            encoding="ascii",
        )
        pending.replace(path)

    with socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(IPV4_ETHERTYPE)) as frames:
        frames.settimeout(0.1)
        publish()
        deadline = time.monotonic() + 0.1
        while True:
            try:
                # Read only the headers. The IPv4 total length records the payload size.
                frame, packet_address = frames.recvfrom(134)
            except TimeoutError:
                pass
            else:
                if packet_address[2] != socket.PACKET_OUTGOING:
                    sample = flight_sample(frame)
                    if sample is not None:
                        address, syn_ack, payload_bytes = sample
                        connections, payload = totals[address]
                        totals[address] = (connections + syn_ack, payload + payload_bytes)
            if time.monotonic() >= deadline:
                publish()
                deadline = time.monotonic() + 0.1


if __name__ == "__main__":
    observe(socket.gethostname())
