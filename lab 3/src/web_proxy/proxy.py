"""Reverse routing, round-robin selection and a bounded TTL cache."""

import http.client
import time
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Lock
from urllib.parse import urlsplit

from .http import CORRELATION_HEADER, HTTPError, Response, log_event
from .warehouse import PROXY_TOKEN_HEADER


RETRYABLE = (502, 503, 504)
FORWARDED = ("Accept", "Content-Type", "From", "If-Modified-Since", CORRELATION_HEADER)
RESPONSE_HEADERS = ("Content-Type", "Cache-Control", "Vary", "Location", "Last-Modified", "X-Warehouse")
MAX_UPSTREAM_BODY = 32 * 1024 * 1024
MAX_CACHED_BODY = 256 * 1024


@dataclass(frozen=True)
class Backend:
    host: str
    port: int

    @classmethod
    def from_url(cls, url):
        parsed = urlsplit(url)
        if (parsed.scheme != "http" or not parsed.hostname or parsed.username is not None
                or parsed.path not in ("", "/") or parsed.query or parsed.fragment or "?" in url or "#" in url
                or any(char.isspace() or ord(char) < 32 for char in url) or parsed.port == 0):
            raise ValueError("Warehouse URL must be an HTTP origin, such as http://127.0.0.1:9001")
        return cls(parsed.hostname, parsed.port or 80)


class ResponseCache:
    def __init__(self, ttl, capacity):
        self.ttl = ttl
        self.capacity = capacity
        self.entries = OrderedDict()
        self.lock = Lock()
        self.generation = 0
        self.writes = 0

    def lookup(self, key):
        with self.lock:
            if not self.ttl or self.writes:
                return None, None
            entry = self.entries.get(key)
            if entry is not None:
                deadline, response = entry
                if deadline > time.monotonic():
                    self.entries.move_to_end(key)
                    return response, self.generation
                del self.entries[key]
            return None, self.generation

    def store(self, key, generation, response):
        if len(response.body) > MAX_CACHED_BODY:
            return
        with self.lock:
            if self.writes or self.generation != generation:
                return
            self.entries[key] = time.monotonic() + self.ttl, response
            self.entries.move_to_end(key)
            while len(self.entries) > self.capacity:
                self.entries.popitem(last=False)

    @contextmanager
    def writing(self):
        with self.lock:
            self.writes += 1
            self.generation += 1
            self.entries.clear()
        try:
            yield
        finally:
            with self.lock:
                self.writes -= 1


class ProxyController:
    component = "proxy"

    def __init__(self, backends, token, *, cache_ttl=10, cache_capacity=128, upstream_timeout=3):
        self.backends = tuple(backends)
        if not self.backends:
            raise ValueError("At least one warehouse is required")
        self.token = token
        self.cache = ResponseCache(cache_ttl, cache_capacity)
        self.upstream_timeout = upstream_timeout
        self.next_index = 0
        self.lock = Lock()

    def ordered_backends(self):
        with self.lock:
            start = self.next_index
            self.next_index = (start + 1) % len(self.backends)
        return self.backends[start:] + self.backends[:start]

    def handle(self, method, route, target, headers, body):
        outbound = {PROXY_TOKEN_HEADER: self.token, "Connection": "close"}
        for name in FORWARDED:
            values = headers.get_all(name, [])
            if len(values) > 1 and name != "Accept":
                raise HTTPError(400, f"Duplicate {name} header")
            if any(char in "\r\n\x00" for value in values for char in value):
                raise HTTPError(400, f"Invalid {name} header")
            if values:
                outbound[name] = ", ".join(values)

        if method != "GET":
            with self.cache.writing():
                return self.forward(method, target, outbound, body)

        directives = cache_directives(headers.get_all("Cache-Control", []))
        if (not self.cache.ttl or route not in ("/employee", "/employees") or "If-Modified-Since" in headers
                or directives.intersection({"no-cache", "no-store", "max-age"})):
            return with_cache_status(self.forward(method, target, outbound, body), "BYPASS")
        key = target, outbound.get("Accept")
        cached, generation = self.cache.lookup(key)
        if cached is not None:
            return with_cache_status(cached, "HIT")
        response = self.forward(method, target, outbound, body)
        response_directives = cache_directives([response.headers.get("Cache-Control", "")])
        if (generation is not None and response.status == 200
                and not response_directives.intersection({"no-cache", "no-store", "private"})):
            self.cache.store(key, generation, response)
        return with_cache_status(response, "MISS")

    def forward(self, method, target, outbound, body):
        last_response = None
        for attempt, backend in enumerate(self.ordered_backends(), 1):
            fields = {"component": self.component, "correlationId": outbound[CORRELATION_HEADER],
                      "attempt": attempt, "backend": f"{backend.host}:{backend.port}", "method": method}
            connection = http.client.HTTPConnection(backend.host, backend.port, timeout=self.upstream_timeout)
            try:
                try:
                    connection.connect()
                except OSError as error:
                    log_event("proxy.upstream", **fields, outcome="connect_error", error=type(error).__name__)
                    continue
                connection.request(method, target, body=body if method != "GET" else None, headers=outbound)
                with connection.getresponse() as upstream:
                    response_body = upstream.read(MAX_UPSTREAM_BODY + 1)
                    if len(response_body) > MAX_UPSTREAM_BODY:
                        raise HTTPError(502, "Warehouse response is too large")
                    if upstream.length:
                        raise http.client.IncompleteRead(response_body, upstream.length)
                    response_headers = {
                        name: value for name in RESPONSE_HEADERS if (value := upstream.getheader(name)) is not None
                    }
                    response = Response(upstream.status, response_body, response_headers)
                log_event("proxy.upstream", **fields, outcome="response", status=response.status)
                if method != "GET" or response.status not in RETRYABLE:
                    return response
                last_response = response
            except (OSError, http.client.HTTPException) as error:
                log_event("proxy.upstream", **fields, outcome="transport_error", error=type(error).__name__)
                # Once a write starts, a lost response cannot tell us whether it committed.
                if method != "GET":
                    raise HTTPError(502, "Warehouse connection dropped during write") from error
            finally:
                connection.close()
        if last_response is not None:
            return last_response
        raise HTTPError(503, "No warehouse is available")


def with_cache_status(response, status):
    return Response(response.status, response.body, {**response.headers, "X-Cache": status})


def cache_directives(lines):
    return {value.partition("=")[0].strip().lower() for line in lines for value in line.split(",")}
