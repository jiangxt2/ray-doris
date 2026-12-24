"""Serve the slow suite's Doris HTTP endpoints over TLS in the FE network namespace."""

from __future__ import annotations

import http.client
import ssl
import threading
from collections.abc import Iterator
from contextlib import ExitStack, closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, urlunsplit

FE_HTTPS_PORT = 18443
BACKEND_HTTPS_PORTS = {
    "10.253.0.3": 18451,
    "10.253.0.4": 18452,
    "10.253.0.5": 18453,
}
MAX_BODY_BYTES = 64 * 1024 * 1024
HOP_HEADERS = {"connection", "keep-alive", "te", "trailer", "transfer-encoding", "upgrade"}


class DorisHTTPSHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 180

    def do_POST(self) -> None:
        if self.server.server_port != FE_HTTPS_PORT or not self.path.endswith("/_query_plan"):
            self.send_error(404)
            return
        self._forward("127.0.0.1", 8030)

    def do_PUT(self) -> None:
        if not self.path.endswith("/_stream_load"):
            self.send_error(404)
            return
        if self.server.server_port == FE_HTTPS_PORT:
            self._forward("127.0.0.1", 8030)
            return
        backend = next(
            address
            for address, port in BACKEND_HTTPS_PORTS.items()
            if port == self.server.server_port
        )
        self._forward(backend, 8040)

    def log_request(self, code: int | str = "-", size: int | str = "-") -> None:
        self.log_message("%s to Doris on %s: %s", self.command, self.server.server_port, code)

    def _forward(self, host: str, port: int) -> None:
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.send_error(400)
            return
        if not 0 <= length <= MAX_BODY_BYTES or "Transfer-Encoding" in self.headers:
            self.send_error(413)
            return

        body = self.rfile.read(length)
        if len(body) != length:
            self.send_error(400)
            return
        headers = {
            key: value for key, value in self.headers.items() if key.lower() not in HOP_HEADERS
        }
        with closing(http.client.HTTPConnection(host, port, timeout=180)) as connection:
            try:
                connection.request(self.command, self.path, body=body, headers=headers)
                with connection.getresponse() as upstream:
                    response_headers = list(self._response_headers(upstream))
                    payload = upstream.read(MAX_BODY_BYTES + 1)
                    status = upstream.status
            except (OSError, ValueError, http.client.HTTPException):
                # A lost BE response is ambiguous for the client. Close the connection
                # so an HTTP status manufactured by this fixture cannot replace it.
                self.close_connection = True
                return
        if len(payload) > MAX_BODY_BYTES:
            self.close_connection = True
            return
        self.send_response(status)
        for key, value in response_headers:
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(payload)
        self.close_connection = True

    def _response_headers(self, response: http.client.HTTPResponse) -> Iterator[tuple[str, str]]:
        for key, value in response.getheaders():
            name = key.lower()
            if name in HOP_HEADERS or name == "content-length":
                continue
            if name == "location" and self.server.server_port == FE_HTTPS_PORT:
                target = urlsplit(value)
                if (
                    target.scheme == "http"
                    and target.hostname == "fe"
                    and target.port in BACKEND_HTTPS_PORTS.values()
                ):
                    value = urlunsplit(
                        ("https", f"fe:{target.port}", target.path, target.query, "")
                    )
            yield key, value


def main() -> None:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain("/tls/ingress.pem")
    with ExitStack() as stack:
        servers = []
        for port in (FE_HTTPS_PORT, *BACKEND_HTTPS_PORTS.values()):
            server = stack.enter_context(ThreadingHTTPServer(("0.0.0.0", port), DorisHTTPSHandler))
            server.socket = context.wrap_socket(
                server.socket, server_side=True, do_handshake_on_connect=False
            )
            servers.append(server)
        for server in servers[1:]:
            threading.Thread(target=server.serve_forever, daemon=True).start()
        servers[0].serve_forever()


if __name__ == "__main__":
    main()
