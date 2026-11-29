"""Shared HTTP framing for the warehouse and its reverse proxy."""

import json
import re
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


MAX_BODY = 64 * 1024
ROUTES = {
    "/employee": ("GET", "PUT", "POST"),
    "/employees": ("GET",),
    "/update/employees": ("GET",),
    "/health": ("GET",),
}


class HTTPError(Exception):
    def __init__(self, status, message, headers=None):
        super().__init__(message)
        self.status = status
        self.headers = headers or {}


@dataclass(frozen=True)
class Response:
    status: int
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)


def encode_json(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False, separators=(",", ":")).encode()


class RequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        self.request.settimeout(self.server.client_timeout)
        super().setup()

    def do_GET(self):
        self.dispatch()

    def do_PUT(self):
        self.dispatch()

    def do_POST(self):
        self.dispatch()

    def dispatch(self):
        if any(token.strip().lower() == "close"
               for value in self.headers.get_all("Connection", []) for token in value.split(",")):
            self.close_connection = True
        try:
            # Check the original target because BaseHTTPRequestHandler normalizes leading //.
            target = self.requestline.split()[1]
            if (not target.startswith("/") or target.startswith("//") or "#" in target
                    or not target.isascii() or any(ord(char) < 33 or ord(char) == 127 for char in target)):
                raise HTTPError(400, "An origin-form request target is required")
            path = target.partition("?")[0]
            route = path.removesuffix("/")
            if route not in ROUTES:
                raise HTTPError(404, "Unknown endpoint")
            if self.command not in ROUTES[route]:
                raise HTTPError(405, "Method not allowed", {"Allow": ", ".join(ROUTES[route])})
            body = self.read_body()
            response = self.server.controller.handle(self.command, route, target, self.headers, body)
        except HTTPError as error:
            self.close_connection = True
            response = Response(
                error.status, encode_json({"error": str(error)}),
                {"Content-Type": "application/json", "Cache-Control": "no-store", **error.headers},
            )
        if self.server.single_request:
            self.close_connection = True
        try:
            self.send_response(response.status)
            for name, value in response.headers.items():
                self.send_header(name, value)
            if response.status not in (204, 304):
                self.send_header("Content-Length", str(len(response.body)))
            if self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(response.body)
        except OSError:
            self.close_connection = True

    def read_body(self):
        if "Transfer-Encoding" in self.headers:
            raise HTTPError(400, "Transfer-Encoding is unsupported")
        lengths = self.headers.get_all("Content-Length", [])
        if not lengths and self.command != "GET":
            raise HTTPError(411, "Content-Length is required")
        if len(lengths) > 1 or (lengths and not re.fullmatch(r"[0-9]{1,10}", lengths[0])):
            raise HTTPError(400, "Invalid Content-Length")
        length = int(lengths[0]) if lengths else 0
        if length > MAX_BODY:
            raise HTTPError(413, "Request body exceeds 64 KiB")
        if self.command == "GET" and length:
            raise HTTPError(400, "GET requests must not contain a body")
        try:
            body = self.rfile.read(length)
        except TimeoutError as error:
            raise HTTPError(408, "Timed out reading request body") from error
        if len(body) != length:
            raise HTTPError(400, "Incomplete request body")
        return body


class LabHTTPServer(ThreadingHTTPServer):
    def __init__(self, address, controller, *, single_request=False, client_timeout=15):
        self.controller = controller
        self.single_request = single_request
        self.client_timeout = client_timeout
        super().__init__(address, RequestHandler)
