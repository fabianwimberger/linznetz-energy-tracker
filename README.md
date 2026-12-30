# LinzNetz Energy Tracker

[![CI](https://github.com/fabianwimberger/linznetz-energy-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/fabianwimberger/linznetz-energy-tracker/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/fabianwimberger/linznetz-energy-tracker/branch/main/graph/badge.svg)](https://codecov.io/gh/fabianwimberger/linznetz-energy-tracker)
[![Docker](https://github.com/fabianwimberger/linznetz-energy-tracker/actions/workflows/docker-publish.yml/badge.svg)](https://github.com/fabianwimberger/linznetz-energy-tracker/pkgs/container/linznetz-energy-tracker)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Self-hosted dashboard for the CSV exports of Austrian smart meters.

**[Documentation](https://fabianwimberger.github.io/linznetz-energy-tracker/)** · [Releases](https://github.com/fabianwimberger/linznetz-energy-tracker/releases)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/demo-dark.gif">
  <img alt="docker compose up in a terminal, then a CSV file is imported in the browser and the chart switches from daily to weekly and monthly totals" src="assets/demo-light.gif" width="100%">
</picture>

> [!WARNING]
> The app has no login. Keep it on your own network or put it [behind one](https://fabianwimberger.github.io/linznetz-energy-tracker/guide/deployment/).

## Quick Start

```bash
git clone https://github.com/fabianwimberger/linznetz-energy-tracker.git
cd linznetz-energy-tracker
docker compose up -d
```

Open `http://localhost:8000` and drop a CSV file under **Import**. [Installation](https://fabianwimberger.github.io/linznetz-energy-tracker/getting-started/install/) also covers `docker run` and building from source.

## How It Works

```mermaid
flowchart LR
  U([CSV upload]):::ext --> I
  F([Portal fetch]):::ext --> I
  I[Import<br/>skip known files] --> DB
  DB[(SQLite<br/>readings)]:::store --> A
  A[Aggregate<br/>average and forecast] --> C([Charts]):::out
  classDef default fill:#868d8614,stroke:#868d86
  classDef ext stroke:#868d86,stroke-dasharray:4 3
  classDef store fill:#c9822426,stroke:#c98224
  classDef out fill:#c9822466,stroke:#c98224
```

Both export formats are detected. Files you already imported are skipped.

Independent project, not affiliated with Linz Netz GmbH.

## License

[MIT](LICENSE). Third-party components are listed under [Licenses](https://fabianwimberger.github.io/linznetz-energy-tracker/project/licenses/).
