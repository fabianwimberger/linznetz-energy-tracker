---
icon: lucide/git-pull-request
---

# Contributing

The repository files are authoritative:
[CONTRIBUTING.md](https://github.com/fabianwimberger/linznetz-energy-tracker/blob/main/CONTRIBUTING.md)
covers issues, branches, commit conventions and licensing.

## Development

```bash
uv sync --extra dev
make setup        # Download vendor libraries
make test         # Run the test suite
make lint         # Run linters
make typecheck    # Run type checker
make format       # Format code

# Run locally
env DATA_DIR=./data STATIC_DIR=./static .venv/bin/python app.py
```

## Documentation site

The site is built with Zensical from `docs/` and configured in `zensical.toml`.
For documentation changes, build it with strict warnings as errors:

```bash
uvx --from zensical==0.1.8 zensical build --clean --strict
```

The [Documentation workflow](https://github.com/fabianwimberger/linznetz-energy-tracker/blob/main/.github/workflows/docs.yml)
builds the site and deploys it to GitHub Pages from `main`.
