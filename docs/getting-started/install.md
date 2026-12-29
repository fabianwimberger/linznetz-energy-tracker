---
icon: lucide/download
---

# Installation

## Docker Compose

```bash
git clone https://github.com/fabianwimberger/linznetz-energy-tracker.git
cd linznetz-energy-tracker
docker compose up -d
```

Open `http://localhost:8000` and upload a CSV.

The pre-built image runs on AMD64 and ARM64. Tags: `latest`, `main`, `vX.Y.Z`,
`vX.Y`, `vX`, and the short commit SHA.

## Docker run

```bash
docker run -d \
  --name linznetz-energy-tracker \
  --restart unless-stopped \
  -p 8000:8000 \
  -v linznetz-energy-tracker-data:/app/data \
  -e TZ=Europe/Vienna \
  ghcr.io/fabianwimberger/linznetz-energy-tracker:latest
```

The SQLite database and upload staging live in `/app/data`. Environment
variables and portal auto-fetch credentials are described in
[Configuration](../guide/configuration.md).

## Build from source

```bash
cp docker-compose.override.yml.example docker-compose.override.yml
make build
make up
```

## First start

Upload a CSV export under **Upload**. Accepted CSV layouts and the export
endpoint are described in [CSV format](../help/csv-format.md). The app has no
built-in authentication; before exposing it, see
[Production deployment](../guide/deployment.md).
