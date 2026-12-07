import os
import signal
import sys
import threading
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.api.main import build_app
from src.integration_service.rpc_service import RpcBrokerServer


def main() -> None:
    host = os.environ.get("LAB1_HOST", "127.0.0.1")
    port = int(os.environ.get("LAB1_PORT", "8765"))
    storage_path = os.environ.get("LAB1_BROKER_STORE", "data/service-broker.sqlite3")
    _, broker = build_app(storage_path, log_path=os.environ.get("LAB1_LOG_PATH") or None)
    try:
        server = RpcBrokerServer(broker, host=host, port=port)
        stopped = threading.Event()
        signal.signal(signal.SIGINT, lambda *_: stopped.set())
        signal.signal(signal.SIGTERM, lambda *_: stopped.set())

        server.start()
        try:
            print(f"Lab 1 broker listening at http://{server.address.host}:{server.address.port}", flush=True)
            while not stopped.wait(1):
                pass
        finally:
            server.stop()
    finally:
        broker.close()


if __name__ == "__main__":
    main()
