# ADR 0002 — Warehouse, proxy și publicarea evenimentelor

**Stare** · Acceptat pentru Lab 3

## Server și stocare

Folosim `ThreadingHTTPServer` și `http.client` din biblioteca standard pentru a exersa rutarea HTTP, negocierea JSON/XML și gestionarea conexiunilor HTTP/1.1 cu puține dependențe. Implementarea este destinată laboratorului pe o rețea locală. Un worker poate rămâne ocupat până la expirarea timpului de așteptare al conexiunii.

SQLite oferă tranzacții și un cursor monoton de revizii într-un singur fișier de pe discul local. Fiecare cerere are propria conexiune. `BEGIN IMMEDIATE` serializează scrierile înainte de citirea documentului pe care urmează să-l modifice. Actualizarea și revizia aferentă unui `POST` sunt vizibile împreună după commit. Nodurile DW văd aceeași stare confirmată când deschid tranzacții noi pe același fișier. Topologia suportată include două procese DW pe aceeași mașină, o bază locală comună și un singur proxy prin care trec scrierile. Partajarea fișierului pe un filesystem de rețea sau folosirea mai multor fișiere SQLite ar necesita o altă strategie de consistență.

## Cache și invalidare

Cheia pentru răspunsurile eligibile include URL-ul și `Accept`. Cache-ul local are TTL și capacitate limitată. La începutul unui `PUT` sau `POST`, proxy-ul avansează generația, golește cache-ul și incrementează contorul scrierilor active. Citirile pot continua către DW, iar cache-ul rămâne indisponibil cât timp există o scriere activă. O citire aflată deja în curs poate răspunde cu starea observată înainte de commit, dar poate popula cache-ul doar dacă generația ei este încă actuală. Polling-ul și health check-ul merg de fiecare dată la DW.

Invalidarea este locală proxy-ului. Scrierile directe la DW sau prin alt proxy pot lăsa o copie cache până la expirarea TTL-ului. După un timeout în timpul unei scrieri, DW poate încă finaliza tranzacția. În acel interval, un GET poate citi valoarea anterioară și o poate păstra până la TTL. Pentru verificare imediată după un rezultat ambiguu, clientul poate citi cu `Cache-Control: no-cache` sau poate urmări reviziile.

## Rutare, retry și corelare

Un contor round-robin alege primul DW. Proxy-ul poate încerca alt nod dacă deschiderea conexiunii eșuează înainte de trimiterea cererii. După trimitere, numai GET poate fi retrimis la următorul nod, la o eroare de transport sau un răspuns `502`, `503` ori `504`. Fiecare nod este încercat cel mult o dată pentru o cerere. O scriere cu răspuns pierdut poate fi deja confirmată în SQLite, astfel că proxy-ul returnează o eroare fără să o retrimită.

ID-ul din `X-Correlation-ID` se păstrează între client, încercările upstream și DW. Dacă lipsește, primul server îl generează. Logurile JSON folosesc `correlationId` și înregistrează ruta, statusul sau rezultatul încercării upstream. Un HIT se corelează doar cu logul proxy-ului pentru cererea curentă.

## Broker

În modul `--employee-events`, DW pune mesajul `employee.changed` în outbox-ul din aceeași bază și tranzacție cu scrierea. Un singur proces `relay` transmite în ordinea outbox-ului către brokerul durabil Lab 1–2 prin adaptorul TCP generic, care acceptă tipuri de evenimente și payload-uri JSON. Un mesaj rămâne în outbox până când brokerul confirmă acceptarea. Dacă confirmarea se pierde sau relay-ul se oprește după acceptare, retransmiterea poate produce duplicate cu același `Message.id`. Consumatorii pot deduplica după acest ID. Livrarea de la broker la un abonat folosește ACK, retry și DLQ din laboratorul de mesagerie.
