---
icon: lucide/download
---

# Installation

You need Docker. The image runs on AMD64 and ARM64.

## 1. Start the app

=== "Docker Compose"

    ```bash
    git clone https://github.com/fabianwimberger/linznetz-energy-tracker.git
    cd linznetz-energy-tracker
    docker compose up -d
    ```

=== "Docker run"

    ```bash
    docker run -d \
      --name linznetz-energy-tracker \
      --restart unless-stopped \
      -p 8000:8000 \ # (1)!
      -v linznetz-energy-tracker-data:/app/data \ # (2)!
      -e TZ=Europe/Vienna \
      ghcr.io/fabianwimberger/linznetz-energy-tracker:latest
    ```

    1.  Change the first number if port 8000 is taken.
    2.  The database lives here. Back up this volume.

=== "From source"

    ```bash
    cp docker-compose.override.yml.example docker-compose.override.yml
    make build
    make up
    ```

With Compose, the container is up when the output ends like this:

![Terminal output of docker compose up -d: network and volume created, container started](../assets/start-light.webp#only-light)
![Terminal output of docker compose up -d: network and volume created, container started](../assets/start-dark.webp#only-dark)

## 2. Import your data

Open `http://localhost:8000` and drop the CSV export from the grid operator's portal under **Import**. Both formats are [detected automatically](../help/csv-format.md).

<figure markdown="span">
  ![Dashboard with the import area on the right](../assets/dashboard-light.webp#only-light)
  ![Dashboard with the import area on the right](../assets/dashboard-dark.webp#only-dark)
  <figcaption>Daily view after importing three years of data</figcaption>
</figure>

## 3. Fetch new days automatically <small>optional</small>

To use the **Fetch latest from LinzNetz** button, set your portal login first. See [Configuration](../guide/configuration.md#portal-fetch).

??? info "Image tags"

    | Tag | Points to |
    |---|---|
    | `latest` | Newest release |
    | `1.7.2`, `1.7`, `1` | A release, its minor or its major line |
    | `main` | Current state of the main branch |
    | short commit SHA | One exact build |
