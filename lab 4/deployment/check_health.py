"""Probe one container without putting the proxy token in command arguments."""

import os
import sys
from urllib.request import Request, urlopen


port = int(sys.argv[1])
headers = {"X-Proxy-Token": os.environ["PAD_PROXY_TOKEN"]} if len(sys.argv) > 2 else {}
with urlopen(Request(f"http://127.0.0.1:{port}/health", headers=headers), timeout=4) as response:
    if response.status != 200:
        raise SystemExit(f"Health check returned {response.status}")
