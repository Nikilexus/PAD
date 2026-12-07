"""Run the Lab 3 warehouse, reverse proxy or event relay."""

import argparse
import logging
import math
import os
import re
from contextlib import closing

from src.integration_service.socket_transport import SocketSender, TransportAddress

from .http import LabHTTPServer, log_event
from .proxy import Backend, ProxyController
from .relay import relay_events
from .warehouse import WarehouseController, WarehouseStore


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    warehouse = commands.add_parser("warehouse", help="serve the employee warehouse")
    warehouse.add_argument("--port", type=int, default=9001)
    warehouse.add_argument("--db", default="data/warehouse.sqlite3")
    warehouse.add_argument("--name", default="dw")
    warehouse.add_argument("--behind-proxy", action="store_true",
                           help="require the matching PAD_PROXY_TOKEN from the proxy")
    warehouse.add_argument("--employee-events", action="store_true", help="enqueue employee changes for the broker")

    relay = commands.add_parser("relay", help="publish queued employee events to a TCP broker")
    relay.add_argument("--db", default="data/warehouse.sqlite3")
    relay.add_argument("--broker-host", default="127.0.0.1")
    relay.add_argument("--broker-port", type=int, required=True)

    proxy = commands.add_parser("proxy", help="serve the reverse proxy")
    proxy.add_argument("--port", type=int, default=8080)
    proxy.add_argument("--backend", action="append", required=True, help="warehouse HTTP origin (repeatable)")
    proxy.add_argument("--cache-ttl", type=float, default=10, help="cache lifetime in seconds (0 disables)")
    proxy.add_argument("--cache-capacity", type=int, default=128, help="maximum cached responses")
    proxy.add_argument("--upstream-timeout", type=float, default=3)
    for command in (warehouse, proxy):
        command.add_argument("--host", default="127.0.0.1")

    args = parser.parse_args()
    if args.command == "relay":
        if not 1 <= args.broker_port <= 65535:
            parser.error("broker port must be between 1 and 65535")
        address = TransportAddress(args.broker_host, args.broker_port)
        try:
            relay_events(WarehouseStore(args.db), SocketSender(address))
        except KeyboardInterrupt:
            pass
        return
    if not 0 <= args.port <= 65535:
        parser.error("port must be between 0 and 65535")
    token = os.environ.get("PAD_PROXY_TOKEN") if args.command == "proxy" or args.behind_proxy else None
    if (args.command == "proxy" or args.behind_proxy) and not re.fullmatch(r"[!-~]{1,512}", token or ""):
        parser.error("set PAD_PROXY_TOKEN to a shared token containing printable ASCII without spaces")
    if args.command == "warehouse":
        if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", args.name):
            parser.error("warehouse name must contain 1–64 letters, digits, dots, dashes or underscores")
        store = WarehouseStore(args.db, employee_events=args.employee_events)
        controller = WarehouseController(store, args.name, token)
    else:
        if not math.isfinite(args.cache_ttl) or args.cache_ttl < 0 or not 1 <= args.cache_capacity <= 4096:
            parser.error("use a finite nonnegative cache TTL and a cache capacity between 1 and 4096")
        if not math.isfinite(args.upstream_timeout) or args.upstream_timeout <= 0:
            parser.error("upstream timeout must be finite and positive")
        try:
            backends = [Backend.from_url(url) for url in args.backend]
        except ValueError as error:
            parser.error(str(error))
        controller = ProxyController(backends, token, cache_ttl=args.cache_ttl,
                                     cache_capacity=args.cache_capacity, upstream_timeout=args.upstream_timeout)
    with closing(LabHTTPServer((args.host, args.port), controller, single_request=args.command == "warehouse")) as server:
        host, port = server.server_address
        log_event("http.listening", component=args.command, host=host, port=port)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
