# Sequence Diagram

```mermaid
sequenceDiagram
    participant Producer as order-service
    participant Broker as integration-service broker
    participant Store as SQLite backup
    participant Worker as delivery jobs
    participant Billing as billing-consumer
    participant Warehouse as warehouse-consumer
    participant DLQ as dead-letter queue

    Producer->>Broker: publish order.created
    Broker->>Store: commit pending deliveries
    Store-->>Broker: committed
    Broker-->>Producer: published (accepted durably)
    Worker->>Store: claim queued delivery (inflight)
    par independent receivers
        Worker->>Billing: deliver message
        Billing-->>Worker: ACK
        Worker->>Store: remove acknowledged delivery
    and
        Worker->>Warehouse: deliver message
        Warehouse-->>Worker: ACK
        Worker->>Store: remove acknowledged delivery
    end

    alt consumer fails before ACK
        Worker->>Billing: deliver message
        Billing--xWorker: NACK / exception
        Worker->>Store: schedule retry with backoff
        Worker->>Billing: retry after delay
        Billing-->>Worker: ACK
    else repeated failure
        Worker->>DLQ: persist after max attempts
    else disconnect or ACK timeout
        Worker->>Broker: unsubscribe live receiver
        Worker->>Store: retain unacknowledged delivery
    end
```
