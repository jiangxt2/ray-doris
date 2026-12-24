from __future__ import annotations

import http.client
import io
import socket
import struct
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from tests.slow_integration import _https_server
from tests.slow_integration._observe_flight import flight_sample


@pytest.mark.parametrize(
    ("method", "endpoint", "port", "target", "status", "redirect"),
    [
        pytest.param("POST", "_query_plan", 18443, ("127.0.0.1", 8030), 200, None, id="query-plan"),
        pytest.param(
            "PUT",
            "_stream_load",
            18443,
            ("127.0.0.1", 8030),
            307,
            "https://fe:18452/api/db/t/_stream_load",
            id="fe-redirect",
        ),
        pytest.param("PUT", "_stream_load", 18452, ("10.253.0.4", 8040), 200, None, id="be-load"),
    ],
)
def test_https_listener_forwards_to_doris(
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    endpoint: str,
    port: int,
    target: tuple[str, int],
    status: int,
    redirect: str | None,
) -> None:
    path = f"/api/db/t/{endpoint}"
    response_body = b"" if redirect else b"result"
    upstream_response = MagicMock(spec=http.client.HTTPResponse)
    upstream_response.status = status
    upstream_response.getheaders.return_value = (
        [("Location", "http://reader:fixture@fe:18452/api/db/t/_stream_load")]
        if redirect
        else [("Content-Type", "application/json")]
    )
    upstream_response.read.return_value = response_body

    connection = Mock(spec=http.client.HTTPConnection)
    connection.getresponse.return_value = upstream_response
    upstream_response.__enter__.return_value = upstream_response
    connect = Mock(return_value=connection)
    monkeypatch.setattr(_https_server.http.client, "HTTPConnection", connect)

    client = Mock()
    client.makefile.return_value = io.BytesIO(
        f"{method} {path} HTTP/1.1\r\nHost: fe:{port}\r\n".encode("ascii")
        + b"Authorization: Basic fixture\r\nContent-Length: 7\r\nConnection: close\r\n\r\npayload"
    )
    wire = bytearray()
    client.sendall.side_effect = wire.extend
    _https_server.DorisHTTPSHandler(client, ("127.0.0.1", 0), SimpleNamespace(server_port=port))

    connect.assert_called_once_with(*target, timeout=180)
    connection.request.assert_called_once_with(
        method,
        path,
        body=b"payload",
        headers={"Host": f"fe:{port}", "Authorization": "Basic fixture", "Content-Length": "7"},
    )
    connection.close.assert_called_once()

    client.makefile.return_value = io.BytesIO(wire)
    result = http.client.HTTPResponse(client)
    result.begin()
    assert result.status == status
    assert result.getheader("Location") == redirect
    assert result.read() == response_body


def _tcp_frame(address: str, port: int, flags: int, payload_size: int) -> bytes:
    ethernet = bytes(12) + b"\x08\x00"
    ipv4 = struct.pack(
        "!BBHHHBBH4s4s",
        0x45,
        0,
        40 + payload_size,
        0,
        0,
        64,
        socket.IPPROTO_TCP,
        0,
        socket.inet_aton(address),
        socket.inet_aton("10.253.0.11"),
    )
    tcp = struct.pack("!HHIIBBHHH", port, 50000, 0, 0, 0x50, flags, 0, 0, 0)
    # The observer can read a truncated frame and derive the payload size from the IP header.
    return ethernet + ipv4 + tcp


@pytest.mark.parametrize(
    ("address", "port", "flags", "payload_size", "expected"),
    [
        pytest.param("10.253.0.3", 8050, 0x12, 0, ("10.253.0.3", 1, 0), id="syn-ack"),
        pytest.param("10.253.0.4", 8050, 0x18, 120, ("10.253.0.4", 0, 120), id="payload"),
        pytest.param("10.253.0.5", 8050, 0x10, 0, None, id="ack-only"),
        pytest.param("10.253.0.5", 8040, 0x18, 120, None, id="non-flight-port"),
        pytest.param("10.253.0.2", 8050, 0x18, 120, None, id="non-backend"),
    ],
)
def test_flight_sample(
    address: str, port: int, flags: int, payload_size: int, expected: tuple[str, int, int] | None
) -> None:
    assert flight_sample(_tcp_frame(address, port, flags, payload_size)) == expected


def test_flight_sample_ignores_incomplete_frame() -> None:
    assert flight_sample(_tcp_frame("10.253.0.3", 8050, 0x12, 0)[:-1]) is None
