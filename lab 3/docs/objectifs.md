# Objectifs du laboratoire

Source de reference: `Agent mesagerie.pdf`.

## Partie 1 - Socket-uri

| Objectif | Implementation |
| --- | --- |
| Format XML/JSON pentru mesajele transmise | JSON newline-delimited frames in `src/integration_service/protocol.py` |
| Agent de mesagerie intre sender, broker si receiver | TCP and UDP adapters in `src/integration_service/socket_transport.py` |
| Rutare dupa tipul/subiectul mesajului | `Broker.subscribe(event_type, consumer)` and socket `subscribe` action |
| Tratarea mesajelor invalide | `ProtocolError` responses without broker crash |
| Protocol de transport selectabil | `python scripts/run_socket_demo.py` opens a terminal menu for TCP or UDP |
| Expeditor si destinatari selectabili | The socket demo lets the user choose one publisher, `send all messages`, and exact receiver targets |
| Caderi de conexiune controlabile | The socket demo lets the user disconnect exact participants or random 30-50% of selected receivers |
| Cereri concurente | TCP uses `ThreadingTCPServer`; UDP handles requests concurrently; delivery workers drain the durable queue outside the publisher request |
| Backup si recuperare la repornire | SQLite transactions persist queued/in-flight deliveries, attempts, backoff, sequence and DLQ; startup requeues unacknowledged work |
| Eliminarea abonatilor deconectati | TCP EOF/ACK deadline and UDP unsubscribe/missing ACK remove live subscriptions; old pending messages survive for reconnection |
| Timeout ACK TCP | Configurable `SocketBrokerServer(ack_timeout=1.0)` bounds the entire ACK frame read |
| Sincronizare si retry | `Condition(RLock())` protects broker state; handlers run outside it; capped exponential backoff between processing retries |
| Versiune | Repository tag `lab1-v1.1` for the Lab 1 release |
| Publisher / Subscriber | Five publishers and ten subscribers configured in `src/api/main.py` |
| Politici de livrare | ACK, NACK, retry, max attempts and DLQ in `Broker` |

## Partie 2 - RPC-uri

| Objectif | Implementation |
| --- | --- |
| Utilizarea unui RPC in loc de socket-uri directe | `MessageBroker.Publish`, `Subscribe` and `Unsubscribe`, and the `MessageReceiver.Deliver` callback in `src/integration_service/grpc_service.py` |
| Reprezentarea datelor | Binary Protocol Buffers on both RPC hops, defined in `contracts/order_rpc.proto` |
| Validarea datelor | Order metadata, the order payload and subscription fields are validated at the RPC boundaries. Invalid requests return `INVALID_ARGUMENT`. |
| Structura si canalele de comunicatie | An individual callback per matching subscriber. The number of logical channels varies with the topic subscriptions. Publisher and receiver communicate through the broker. |
| Procesare concurenta | The gRPC thread pool handles concurrent requests. Broker workers deliver to different receivers concurrently and maintain FIFO order per live receiver. |
| Stocare tranzitorie si persistenta | The synchronized broker uses SQLite in memory for transient runs or a file for durable recovery. Acceptance is returned after the queue commit. |
| Rutare Publisher / Subscriber | The demo uses five publishers, ten subscribers and four topics. A subscriber can receive multiple topics, and a topic can have multiple subscribers. |
| Politici de livrare si erori | Receiver ACK completes delivery. NACK triggers backoff and eventually DLQ. A failed callback or timeout detaches the receiver and keeps its pending messages for reconnection. |

## Verificare

```bash
python -m unittest discover -s tests -p "test_*.py"
python scripts/run_demo.py
python scripts/run_socket_demo.py
python scripts/run_rpc_demo.py
```
