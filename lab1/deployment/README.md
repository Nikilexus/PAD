# Deployment

This lab uses a file-backed SQLite broker, with no external database service.
The Compose bind mount preserves the SQLite queue, consumer effects and JSONL log on the host
across container restarts. Use only one broker process per broker database file.

Copy `../.env.example` to `../.env` to override the Compose environment. Run these commands
from the lab directory:

```bash
docker compose up -d
docker compose ps
curl -fsS http://127.0.0.1:8765/health
```

`LAB1_PORT` controls the published and internal port. `LAB1_BROKER_STORE` selects
the broker database and determines the companion consumer database path.
`LAB1_LOG_PATH` overrides the default JSONL path beside the broker database.
