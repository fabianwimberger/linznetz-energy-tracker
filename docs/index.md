---
icon: lucide/house
---

# LinzNetz Energy Tracker

> **Disclaimer**: This is an independent, community-created project. It is **not affiliated with, endorsed by, or sponsored by Linz Netz GmbH**. "Linz Netz" and its associated logos are trademarks of Linz Netz GmbH. Use of the name is solely for identification and compatibility purposes. Use at your own risk.

A self-hosted dashboard for visualizing electricity consumption from Austrian
smart meter (Smart Meter / Intelligenter Zähler) CSV exports.

For live readings from a Smart Meter Adapter instead of CSV files, see
[SMA Energy Tracker](https://github.com/fabianwimberger/sma-energy-tracker).

## Background

Austrian grid operators (Netzbetreiber) provide smart-meter data as raw CSV
files — either quarter-hourly intervals or daily totals. These exports are
accurate, but spotting trends or comparing seasons in a spreadsheet is tedious.
LinzNetz Energy Tracker imports the CSVs and gives you interactive charts with
moving averages and simple forecasts.

| Desktop | Mobile |
|---------|--------|
| <img src="assets/screenshot-desktop.png" alt="Desktop dashboard with the daily view, a 90-day moving average and seasonal trends" width="720"> | <img src="assets/screenshot-mobile.png" alt="Mobile dashboard" width="260"> |

## Features

- **Quarter-hourly raw view** with your average daily load pattern overlaid
- **Daily / weekly / monthly / yearly** aggregations with moving averages
- **Simple linear forecast** for the current week, month, or year
- **Duplicate import detection** via SHA-256 hashing
- **Handles both formats** from Austrian grid operators:
  - `Datum von / Datum bis / Energiemenge in kWh` (quarter-hourly)
  - `Datum / Energiemenge in kWh` (daily)
- **CSV export** — download quarter-hourly or daily data, re-importable as-is
- **SQLite** — no external database required

## Quick start

```bash
git clone https://github.com/fabianwimberger/linznetz-energy-tracker.git
cd linznetz-energy-tracker
docker compose up -d
```

Open `http://localhost:8000` and upload a CSV. The pre-built image runs on AMD64
and ARM64. See [Installation](getting-started/install.md) for the standalone
`docker run` command, image tags and building from source.

## How it works

```mermaid
flowchart LR
    U[CSV upload] --> I[Import<br/>SHA-256 dedupe]
    F[LinzNetz portal fetch<br/>optional] --> I
    I --> DB[(SQLite<br/>readings + daily summary)]
    DB --> A[Aggregation<br/>moving average, forecast]
    A --> C[Charts]
```

Each file is hashed on import, so uploading the same export twice is a no-op.
Quarter-hourly readings are stored as-is and rolled up into a daily summary
table that the daily, weekly, monthly, and yearly views read from. See
[How it works](guide/how-it-works.md).

## Documentation

- [Installation](getting-started/install.md)
- [How it works](guide/how-it-works.md)
- [Configuration](guide/configuration.md)
- [Production deployment](guide/deployment.md)
- [CSV format](help/csv-format.md)
- [Contributing](project/contributing.md)
- [Security](project/security.md)
- [Licenses](project/licenses.md)
