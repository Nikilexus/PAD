# PAD Lab 2 — Web Proxy

Run the commands from the project root with Python 3.12. The warehouse and proxy use the Python standard library.

## Stage 1 — Run a warehouse directly

```powershell
python -m src.web_proxy warehouse --port 9001 --name dw1
```

In a second PowerShell window, seed the warehouse with XML and fetch the result in JSON or XML.

```powershell
$employee = '<employee><id>1</id><name>Ana</name><team>Sales</team></employee>'
$employee | curl.exe -i -X PUT "http://127.0.0.1:9001/employee/" -H "Content-Type: application/xml" -H "From: hr@example.local" --data-binary "@-"
curl.exe -i "http://127.0.0.1:9001/employee/?id=1" -H "Accept: application/json"
curl.exe -i "http://127.0.0.1:9001/employees/?offset=0&limit=4" -H "Accept: application/xml"
```

## Stage 2 — Run two warehouses behind one proxy

Stop the Stage 1 process with Ctrl+C. Run each pair of commands in its own PowerShell window. Set the same token in all three windows. Both warehouses use `data/warehouse.sqlite3` in the project directory by default, so Stage 1 data is available through either node.

```powershell
$env:PAD_PROXY_TOKEN = 'replace-with-your-local-lab-token'
python -m src.web_proxy warehouse --behind-proxy --port 9001 --name dw1
```

```powershell
$env:PAD_PROXY_TOKEN = 'replace-with-your-local-lab-token'
python -m src.web_proxy warehouse --behind-proxy --port 9002 --name dw2
```

```powershell
$env:PAD_PROXY_TOKEN = 'replace-with-your-local-lab-token'
python -m src.web_proxy proxy --port 8080 --backend "http://127.0.0.1:9001" --backend "http://127.0.0.1:9002" --cache-ttl 10
```

After seeding employee 1 in Stage 1, use a fourth window to observe the proxy. Two identical GETs show `X-Cache: MISS` and `X-Cache: HIT`. After 10 seconds the entry expires. The two uncached health requests show alternating `X-Warehouse` values. Stop either warehouse and repeat a health request to verify failover. Requesting a protected warehouse directly returns HTTP 403.

```powershell
$proxyUrl = 'http://127.0.0.1:8080'
curl.exe -i "$proxyUrl/employee/?id=1"
curl.exe -i "$proxyUrl/employee/?id=1"
curl.exe -i "$proxyUrl/health"
curl.exe -i "$proxyUrl/health"
curl.exe -i "http://127.0.0.1:9001/health"

$change = '<employee><team>Operations</team></employee>'
$change | curl.exe -i -X POST "$proxyUrl/employee/?id=1" -H "Content-Type: application/xml" --data-binary "@-"
curl.exe -i "$proxyUrl/employee/?id=1"
curl.exe -i "$proxyUrl/update/employees/?after=0&limit=10" -H "From: hr@example.local"
```

One HTTP/1.1 connection can carry successive proxy requests. This single curl invocation shows whether curl reused the connection in its verbose output.

```powershell
curl.exe -v "$proxyUrl/health" "$proxyUrl/health"
```

## HTTP endpoints

| Method and path | Behavior |
| --- | --- |
| `GET /employee/?id=1` | Reads one employee. IDs are positive integers. |
| `GET /employees/?offset=0&limit=4` | Lists employees in ascending ID order. The default page size is 50 and the maximum is 100. |
| `PUT /employee/` | Replaces or creates an employee. Supply the ID in the document or query string. The optional `From` header records the source. |
| `POST /employee/?id=1` | Merges top-level fields into an existing employee and records a revision when the document changes. |
| `GET /update/employees/?after=0&limit=10` | Returns revisions after the supplied cursor. Continue with `next_after` while `has_more` is true, and keep the cursor for the next poll. Filter by source using `From` or `source`. The endpoint also accepts `If-Modified-Since` when the cursor is omitted. |
| `GET /health` | Returns the identity of the warehouse serving the request in `X-Warehouse`. |

Use `Content-Type: application/json` or `application/xml` for writes and `Accept` to select the response format. The default format is JSON. JSON employees are objects with arbitrary fields within the request limits. XML writes accept an `employee` element with named children. XML responses include type attributes to preserve nested objects, arrays, numbers, booleans and null values when written back.

Each warehouse handles one HTTP request per worker thread. Separate SQLite connections and transactions protect shared data and commit edits together with their revisions. Use a local disk and the same absolute database path if the warehouses start from different working directories.

The proxy keeps client HTTP/1.1 connections open and rotates among configured warehouses for requests that reach them. It caches successful employee reads by request URL and `Accept` header, clears the cache when a write starts, and bypasses caching for update polls. It probes the next configured warehouse when a connection cannot be established and retries reads after upstream transport failures. Once a write has been sent, the proxy sends it only once.

## Verification

```powershell
python -m unittest tests.integration.test_web_proxy -v
```
