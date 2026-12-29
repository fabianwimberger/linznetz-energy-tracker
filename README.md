# LinzNetz Energy Tracker

[![CI](https://github.com/fabianwimberger/linznetz-energy-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/fabianwimberger/linznetz-energy-tracker/actions)
[![codecov](https://codecov.io/gh/fabianwimberger/linznetz-energy-tracker/branch/main/graph/badge.svg)](https://codecov.io/gh/fabianwimberger/linznetz-energy-tracker)
[![Docker](https://github.com/fabianwimberger/linznetz-energy-tracker/actions/workflows/docker-publish.yml/badge.svg)](https://github.com/fabianwimberger/linznetz-energy-tracker/pkgs/container/linznetz-energy-tracker)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

> **Disclaimer**: This is an independent, community-created project. It is **not affiliated with, endorsed by, or sponsored by Linz Netz GmbH**. "Linz Netz" and its associated logos are trademarks of Linz Netz GmbH. Use of the name is solely for identification and compatibility purposes. Use at your own risk.

Self-hosted dashboard for visualizing electricity consumption from Austrian
smart meter (Smart Meter / Intelligenter Zähler) CSV exports. See the
[documentation](https://fabianwimberger.github.io/linznetz-energy-tracker/) for
configuration, portal auto-fetch, deployment and CSV format.

| Desktop | Mobile |
|---------|--------|
| <img src="assets/screenshot-desktop.png" alt="Desktop dashboard with the daily view, a 90-day moving average and seasonal trends" width="720"> | <img src="assets/screenshot-mobile.png" alt="Mobile dashboard" width="260"> |

For live readings from a Smart Meter Adapter instead of CSV files, see
[SMA Energy Tracker](https://github.com/fabianwimberger/sma-energy-tracker).

## Quick Start

```bash
git clone https://github.com/fabianwimberger/linznetz-energy-tracker.git
cd linznetz-energy-tracker
docker compose up -d
```

Open `http://localhost:8000` and upload a CSV. The pre-built image runs on AMD64
and ARM64. See
[Installation](https://fabianwimberger.github.io/linznetz-energy-tracker/getting-started/install/)
for the standalone `docker run` command, image tags and building from source.

## How It Works

```mermaid
flowchart LR
    U[CSV upload] --> I[Import<br/>SHA-256 dedupe]
    F[LinzNetz portal fetch<br/>optional] --> I
    I --> DB[(SQLite<br/>readings + daily summary)]
    DB --> A[Aggregation<br/>moving average, forecast]
    A --> C[Charts]
```

Each file is hashed on import, so uploading the same export twice is a no-op.
Settings and portal credentials are environment variables; see
[Configuration](https://fabianwimberger.github.io/linznetz-energy-tracker/guide/configuration/).

## Deployment

The app has no built-in authentication; put it behind a reverse proxy with auth
before exposing it. See
[Production deployment](https://fabianwimberger.github.io/linznetz-energy-tracker/guide/deployment/)
and [CSV format](https://fabianwimberger.github.io/linznetz-energy-tracker/help/csv-format/).

## License

MIT — see [LICENSE](LICENSE) and
[Licenses](https://fabianwimberger.github.io/linznetz-energy-tracker/project/licenses/).
