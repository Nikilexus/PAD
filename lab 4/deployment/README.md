# Deployment

For the Lab 3 warehouse and reverse proxy, follow the [AWS runbook](../docs/runbook/lab3.md).

## Lab 1 broker

This lab uses a file-backed SQLite broker, with no external database service.
The demos save queue backups under `data/`. The Compose bind mount preserves these files
on the host across container restarts. Use only one broker process per database file.

For container execution:

```bash
docker compose up
```
