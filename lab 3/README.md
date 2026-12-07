# PAD Lab 3 — Web Proxy

Proxy-ul HTTP/1.1 distribuie cererile round-robin către două noduri Data Warehouse. Nodurile folosesc același fișier SQLite și servesc datele angajaților în JSON sau XML. Proxy-ul păstrează în cache citirile eligibile, invalidează cache-ul la scriere și poate continua pe un alt nod când un DW este indisponibil.

**Versiune** · `1.0.0` · tag Git `lab3-v1.0`

## Verificare automată

Rulează din directorul `lab 3/`, cu Python 3.12. Proxy-ul, DW și integrarea TCP folosesc biblioteca standard.

```powershell
python -m unittest tests.integration.test_web_proxy -v
python -m scripts.verify_lab3
```

Scriptul pornește servere pe porturi locale libere și folosește baze temporare. Verifică secvența `MISS → HIT`, invalidarea după `POST`, failover cu un DW oprit, timeout-ul unui DW lent și livrarea către un abonat al brokerului Lab 1–2. Compară apoi câte 200 de GET-uri cu și fără cache.

| Configurație | Mediană | p95 | Cereri/s |
| --- | ---: | ---: | ---: |
| Fără cache (`--cache-ttl 0`) | 3,634 ms | 28,209 ms | 125,03 |
| Cu cache încălzit | 0,967 ms | 1,260 ms | 916,38 |

Măsurătorile provin dintr-o rulare locală pe Windows, cu cereri secvențiale, o conexiune client nouă la fiecare cerere și cinci cereri de încălzire în fiecare mod. [Fișierul cu măsurători](docs/evidence/cache-benchmark.json)

## Rulare și dovezi

- Comenzi PowerShell pentru DW, proxy, polling și relay. [Runbook Lab 3](docs/runbook/lab3.md)
- Alegerile pentru `http.server`, SQLite, consistență, cache și retry. [ADR 0002](docs/adr/0002-web-proxy.md)
- Statusuri, corpuri HTTP, invalidare și failover. [Rezultatele scenariilor](docs/evidence/scenarios.json)
- Încercările upstream și cererile proxy/DW, corelate prin `correlationId`. [Loguri JSONL](docs/evidence/requests.jsonl)
- Mesajele `employee.changed` primite de abonat și acțiunile brokerului. [Dovada livrării TCP](docs/evidence/broker.json)
