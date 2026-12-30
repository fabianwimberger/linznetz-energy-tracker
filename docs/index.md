---
icon: lucide/house
hide:
  - navigation
  - toc
  - path
---

<div class="hero" markdown>
<div class="hero__text" markdown>

# See where your electricity goes

Drop the CSV export from your Austrian smart meter into a self-hosted dashboard. Daily, weekly, monthly and yearly charts, stored on your own machine.

[Get started](getting-started/install.md){ .md-button .md-button--primary }
[How it works](guide/how-it-works.md){ .md-button }

</div>
<div class="hero__media">
<video class="only-light" src="assets/demo-light.mp4" poster="assets/poster-light.webp" autoplay muted loop playsinline controls aria-label="docker compose up in a terminal, then a CSV file is imported in the browser and the chart switches from daily to weekly and monthly totals"></video>
<video class="only-dark" src="assets/demo-dark.mp4" poster="assets/poster-dark.webp" autoplay muted loop playsinline controls aria-label="docker compose up in a terminal, then a CSV file is imported in the browser and the chart switches from daily to weekly and monthly totals"></video>
</div>
</div>

<div class="grid cards" markdown>

-   :lucide-chart-column: **Five views**

    ---

    Single days in 15-minute steps, or totals by day, week, month and year.

-   :lucide-trending-up: **Trend and forecast**

    ---

    A moving average over every view, and a projection for the running week, month or year.

-   :lucide-file-check: **Import once**

    ---

    Both export formats are detected, and a file you already imported is skipped.

-   :lucide-database: **One container**

    ---

    Data stays in a SQLite file. No external database, no account.

</div>

## Quick start

```bash
git clone https://github.com/fabianwimberger/linznetz-energy-tracker.git
cd linznetz-energy-tracker
docker compose up -d
```

Open `http://localhost:8000` and drop a CSV file under **Import**.

!!! warning "No login"

    Anyone who can reach the app can read and import data. Keep it on your own network or put it [behind a login](guide/deployment.md).

## A closer look

=== "Month"

    ![Monthly totals with a moving average](assets/monthly-light.webp#only-light)
    ![Monthly totals with a moving average](assets/monthly-dark.webp#only-dark)

=== "Single day"

    ![One day in 15-minute steps next to the average day](assets/raw-light.webp#only-light)
    ![One day in 15-minute steps next to the average day](assets/raw-dark.webp#only-dark)

=== "Phone"

    ![The dashboard on a phone](assets/phone-light.webp#only-light){ .phone }
    ![The dashboard on a phone](assets/phone-dark.webp#only-dark){ .phone }

<p class="fine">Screenshots show generated data. Independent project, not affiliated with Linz Netz GmbH.</p>
