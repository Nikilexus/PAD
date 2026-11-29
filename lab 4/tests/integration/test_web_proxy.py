import http.client
import json
import os
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4
from xml.etree import ElementTree

from src.web_proxy.http import LabHTTPServer, Response
from src.web_proxy.proxy import Backend, ProxyController, ResponseCache
from src.web_proxy.warehouse import WarehouseController, WarehouseStore


TOKEN = "integration-token"


class WebProxyTests(unittest.TestCase):
    def setUp(self):
        self.postgres_options = None
        if os.environ.get("PAD_TEST_POSTGRES") == "1":
            import psycopg
            from psycopg import sql

            schema = f"test_{uuid4().hex}"
            with psycopg.connect() as db:
                db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            self.postgres_options = f"-c search_path={schema}"

            def drop_schema():
                with psycopg.connect() as db:
                    db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))

            self.addCleanup(drop_schema)
            return
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name) / "warehouse.sqlite3"

    def serve(self, controller, single_request=False):
        server = LabHTTPServer(("127.0.0.1", 0), controller, single_request=single_request)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def store(self):
        if self.postgres_options is not None:
            from src.web_proxy.postgres import PostgresWarehouseStore

            return PostgresWarehouseStore(options=self.postgres_options)
        return WarehouseStore(self.db)

    def warehouse(self, name="direct", token=None):
        return self.serve(WarehouseController(self.store(), name, token), True)

    def proxy(self, *warehouses, **options):
        backends = [Backend(*server.server_address) for server in warehouses]
        return self.serve(ProxyController(backends, TOKEN, **options))

    def request(self, endpoint, method, target, *, body=None, headers=None, session=None):
        headers = dict(headers or {})
        if isinstance(body, dict):
            body = json.dumps(body).encode()
            headers.setdefault("Content-Type", "application/json")
        connection = session or http.client.HTTPConnection(*endpoint.server_address, timeout=5)
        try:
            connection.request(method, target, body=body, headers=headers)
            with connection.getresponse() as response:
                return response.status, dict(response.getheaders()), response.read()
        finally:
            if session is None:
                connection.close()

    def test_warehouse_crud_formats_and_source_poll(self):
        endpoint = self.warehouse()
        status, headers, body = self.request(
            endpoint, "PUT", "/employee/", body=b"<employee><id>4</id><name>Ana</name></employee>",
            headers={"Content-Type": "text/xml", "Accept": "application/xml", "From": "hr@example.local"},
        )
        self.assertEqual(status, 201)
        self.assertEqual(headers["Location"], "/employee/?id=4")
        self.assertEqual(ElementTree.fromstring(body).findtext("name"), "Ana")
        self.assertEqual(self.request(endpoint, "PUT", "/employee/", body={"id": 2, "name": "Ion"})[0], 201)
        _, _, body = self.request(endpoint, "GET", "/employees/?offset=1&limit=1")
        self.assertEqual(json.loads(body), [{"id": 4, "name": "Ana"}])

        for team in ("Payroll", "Engineering"):
            status, _, body = self.request(endpoint, "POST", "/employee/?id=4", body={"team": team})
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body), {"id": 4, "name": "Ana", "team": team})
        second_node = self.warehouse("another")
        _, _, body = self.request(second_node, "GET", "/update/employees/?limit=1",
                                   headers={"From": "hr@example.local"})
        first_page = json.loads(body)
        self.assertTrue(first_page["has_more"])
        self.assertEqual(first_page["changes"][0]["employee"]["team"], "Payroll")
        _, _, body = self.request(second_node, "GET", f"/update/employees/?after={first_page['next_after']}")
        second_page = json.loads(body)
        self.assertFalse(second_page["has_more"])
        self.assertEqual(second_page["changes"][0]["employee"]["team"], "Engineering")
        _, _, body = self.request(second_node, "GET", "/update/employees/?source=another")
        self.assertEqual(json.loads(body)["changes"], [])
        status, _, body = self.request(second_node, "GET", "/update/employees/",
                                        headers={"If-Modified-Since": "Tue, 01 Jan 2097 00:00:00 GMT"})
        self.assertEqual((status, body), (304, b""))

    def test_typed_xml_round_trip_and_rejected_requests(self):
        endpoint = self.warehouse()
        employee = {"id": 1, "name": "Ștefan", "notes": "first\r\nsecond", "field": True,
                    "work history": [{"salary": 2.5, "end": None}]}
        self.request(endpoint, "PUT", "/employee", body=employee)
        status, headers, xml = self.request(endpoint, "GET", "/employee?id=1",
                                            headers={"Accept": "application/json;q=0.2, application/xml"})
        self.assertEqual(status, 200)
        self.assertEqual(headers["Content-Type"], "application/xml; charset=utf-8")
        _, _, body = self.request(endpoint, "PUT", "/employee", body=xml,
                                   headers={"Content-Type": "application/xml"})
        self.assertEqual(json.loads(body), employee)

        cases = [
            ("GET", "/employee?id=1&id=2", None, {}, 400),
            ("GET", "/employee?id=9", None, {}, 404),
            ("GET", "/employee?id=1", None, {"Accept": "image/png"}, 406),
            ("PUT", "/employee?id=2", {"id": 1}, {}, 400),
            ("PUT", "/employee?id=1", b"<employee/>", {"Content-Type": "text/plain"}, 415),
            ("PUT", "/employee?id=1", b'<!DOCTYPE employee [<!ENTITY x "data">]><employee><name>&x;</name></employee>',
             {"Content-Type": "application/xml"}, 400),
            ("POST", "/employees/", {}, {}, 405),
        ]
        for method, target, data, headers, expected in cases:
            with self.subTest(method=method, target=target, expected=expected):
                self.assertEqual(self.request(endpoint, method, target, body=data, headers=headers)[0], expected)

    def test_replacing_employee_preserves_source_for_later_updates(self):
        first, second = self.warehouse("dw1"), self.warehouse("dw2")
        url = "/employee?id=15"
        status, _, _ = self.request(first, "PUT", url, body={"team": "Sales"}, headers={"From": "hr"})
        self.assertEqual(status, 201)
        status, _, body = self.request(second, "PUT", url, body={"name": "Ana"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"id": 15, "name": "Ana"})
        self.assertEqual(self.request(first, "POST", url, body={"team": "Support"})[0], 200)
        _, _, body = self.request(second, "GET", "/update/employees?source=hr")
        employees = [entry["employee"] for entry in json.loads(body)["changes"]]
        self.assertEqual(employees, [{"id": 15, "name": "Ana", "team": "Support"}])

    def test_database_failure_makes_warehouse_unhealthy(self):
        store = self.store()
        unhealthy = self.serve(WarehouseController(store, "dw1", TOKEN), True)
        healthy = self.warehouse("dw2", TOKEN)
        endpoint = self.proxy(unhealthy, healthy)
        with patch.object(store, "ping", side_effect=store.database_error("offline")):
            with self.assertLogs("src.web_proxy.warehouse", "ERROR"):
                status, headers, _ = self.request(endpoint, "GET", "/health")
        self.assertEqual((status, headers["X-Warehouse"]), (200, "dw2"))

    def test_round_robin_keep_alive_proxy_only_and_shared_data(self):
        dw1, dw2 = self.warehouse("dw1", TOKEN), self.warehouse("dw2", TOKEN)
        endpoint = self.proxy(dw1, dw2, cache_ttl=0)
        self.assertEqual(self.request(dw1, "GET", "/health")[0], 403)
        self.assertEqual(self.request(dw2, "GET", "/health", headers={"X-Proxy-Token": "invalid"})[0], 403)
        connection = http.client.HTTPConnection(*endpoint.server_address, timeout=5)
        self.addCleanup(connection.close)
        status, headers, _ = self.request(endpoint, "PUT", "/employee", body={"id": 1, "name": "Ana"},
                                            headers={"X-Proxy-Token": "ignored"}, session=connection)
        self.assertEqual((status, headers["X-Warehouse"]), (201, "dw1"))
        socket = connection.sock
        self.assertIsNotNone(socket)
        for backend in ("dw2", "dw1", "dw2"):
            status, headers, body = self.request(endpoint, "GET", "/employee?id=1", session=connection)
            self.assertEqual((status, headers["X-Warehouse"]), (200, backend))
            self.assertEqual(json.loads(body)["name"], "Ana")
            self.assertIs(connection.sock, socket)

    def test_cache_variants_ttl_invalidation_and_failover(self):
        dw1, dw2 = self.warehouse("dw1", TOKEN), self.warehouse("dw2", TOKEN)
        endpoint = self.proxy(dw1, dw2, cache_ttl=0.6, upstream_timeout=1)
        employee_url = "/employee?id=1"
        self.request(endpoint, "PUT", employee_url, body={"name": "Ana"})

        def get(accept=None):
            headers = {"Accept": accept} if accept else {}
            return self.request(endpoint, "GET", employee_url, headers=headers)

        self.assertEqual(get()[1]["X-Cache"], "MISS")
        self.assertEqual(get()[1]["X-Cache"], "HIT")
        self.assertEqual(get("application/xml")[1]["X-Cache"], "MISS")
        self.assertEqual(get("application/xml")[1]["X-Cache"], "HIT")
        self.request(endpoint, "POST", employee_url, body={"name": "Mara"})
        _, headers, body = get()
        self.assertEqual(headers["X-Cache"], "MISS")
        self.assertEqual(json.loads(body)["name"], "Mara")
        time.sleep(0.65)
        self.assertEqual(get()[1]["X-Cache"], "MISS")
        dw1.shutdown()
        dw1.server_close()
        for _ in range(2):
            status, headers, _ = self.request(endpoint, "GET", "/health")
            self.assertEqual((status, headers["X-Warehouse"]), (200, "dw2"))
        dw2.shutdown()
        dw2.server_close()
        self.assertEqual(self.request(endpoint, "GET", "/health")[0], 503)

    def test_parallel_edits_are_atomic_across_warehouse_nodes(self):
        endpoint = self.proxy(self.warehouse("dw1", TOKEN), self.warehouse("dw2", TOKEN))
        url = "/employee?id=1"
        self.request(endpoint, "PUT", url, body={"name": "Ada"})
        self.request(endpoint, "GET", url)

        def edit(index):
            return self.request(endpoint, "POST", url, body={f"field_{index}": index})[0]

        with ThreadPoolExecutor(max_workers=8) as pool:
            self.assertEqual(list(pool.map(edit, range(16))), [200] * 16)
        _, headers, body = self.request(endpoint, "GET", url)
        self.assertEqual(headers["X-Cache"], "MISS")
        employee = json.loads(body)
        self.assertEqual(employee, {"id": 1, "name": "Ada", **{f"field_{i}": i for i in range(16)}})
        _, headers, body = self.request(endpoint, "GET", "/update/employees")
        self.assertEqual(headers["X-Cache"], "BYPASS")
        self.assertEqual(len(json.loads(body)["changes"]), 16)

    def test_read_started_before_mutation_cannot_repopulate_cache(self):
        cache = ResponseCache(10, 2)
        _, old_generation = cache.lookup("employee")
        with cache.writing():
            self.assertEqual(cache.lookup("employee"), (None, None))
        cache.store("employee", old_generation, Response(200, b"old"))
        self.assertIsNone(cache.lookup("employee")[0])


if __name__ == "__main__":
    unittest.main()
