<div align="center">

# LH Fleet Logger

**Automated flight data collection for the entire Lufthansa fleet.**

[![Deploy](https://github.com/ChristopherBiel/lhlogging/actions/workflows/deploy.yml/badge.svg)](https://github.com/ChristopherBiel/lhlogging/actions/workflows/deploy.yml)
[![Dashboard](https://img.shields.io/website?url=https%3A%2F%2Flhlogging.biels.net&label=dashboard&up_message=online&down_message=offline)](https://lhlogging.biels.net)
[![Python](https://img.shields.io/badge/python-3.12-3776AB?logo=python&logoColor=white)](https://python.org)
[![PostgreSQL](https://img.shields.io/badge/postgresql-16-4169E1?logo=postgresql&logoColor=white)](https://postgresql.org)
[![Docker](https://img.shields.io/badge/docker-compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![OpenSky](https://img.shields.io/badge/data-OpenSky%20Network-1a1a2e)](https://opensky-network.org/)
[![Credits/day](https://img.shields.io/badge/API%20cost-~2%2C928%20credits%2Fday-yellow)](#credit-budget)

Tracks every Lufthansa aircraft — from A320s to A380s — logging departure/arrival airports, flight times, and route data into a PostgreSQL database. A live monitoring dashboard gives you a bird's-eye view of fleet activity, route frequency, and system health.

[Live Dashboard](https://lhlogging.biels.net) · [Architecture](#architecture) · [Quick Start](#quick-start) · [Configuration](#configuration)

</div>

---

## How It Works

```
                                         ┌──────────────────┐
  ┌──────────────┐    /states/all        │                  │
  │  OpenSky API │◄───── live poll ──────│  State Poller    │──── every 2 min
  └──────────────┘    (all global        │                  │
                       aircraft)         └────────┬─────────┘
                                                  │ positions
                                         ┌────────▼─────────┐
                                         │                  │
                                         │ Flight Detector  │──── every 30 min
                                         │                  │
                                         └────────┬─────────┘
                                                  │ infers flights from
  ┌──────────────┐    Aircraft DB CSV             │ on_ground transitions
  │  OpenSky CSV │◄──────────────────────┐        │
  └──────────────┘                       │        │
                                  ┌──────▼────────▼─────────┐
                                  │       PostgreSQL          │
                                  │       - aircraft          │
                                  │       - positions         │
                                  │       - flights           │
                                  │       - airports          │
                                  │       - batch_runs        │
                                  └────────────┬─────────────┘
                                               │
                                      ┌────────▼────────┐
                                      │   Dashboard      │──── :8080
                                      │   (Flask)        │
                                      └─────────────────┘
```

### The Position-Snapshot Approach

The OpenSky `/states/all` endpoint returns live state vectors for all aircraft globally in a single API call. Every 2 minutes the state poller fetches this snapshot, filters it to the Lufthansa fleet, and stores it in the `positions` table.

The flight detector runs every 30 minutes and walks each aircraft's position history looking for ground/air transitions:
- **Ground → Air** = departure (airport identified from the last ground position lat/lon)
- **Air → Ground** = arrival (airport identified from the first ground position lat/lon)

Landing detection uses OpenSky's `on_ground` flag with a **velocity+altitude fallback**: if `on_ground` is false but velocity < 30 m/s and altitude < 300 m, the aircraft is treated as on the ground. This catches cases where OpenSky's flag is unreliable (e.g. aircraft clearly stationary at an airport but still reporting `on_ground=false`).

Flights that are still in progress are inserted immediately as pending records and updated when the aircraft lands — so a 14-hour flight to Buenos Aires is handled just as well as a 90-minute hop to Munich. Pending flights older than 24 hours are automatically closed (with arrival `UNKN`) and flagged for review, preventing outages from leaving flights stuck open forever.

**Dep == Arr detection:** When a flight's detected departure and arrival airport are the same (e.g. EDDF→EDDF), it usually means the system missed the real arrival and the subsequent departure, merging two separate flights into one. These flights are closed normally but flagged with `needs_review = TRUE` so they are excluded from statistics and can be corrected manually via the [review tool](#review-tool).

Airport identification uses the [OurAirports](https://ourairports.com/) dataset (~6,000 large/medium airports) stored locally, with nearest-neighbour lookup via PostgreSQL's `earthdistance` extension.

### Why Not Per-Aircraft Queries?

OpenSky's `/flights/aircraft` endpoint charges 30 credits per call. Querying all 400+ fleet aircraft twice daily would cost **24,000+ credits/day** — 6× the 4,000 credit budget. The `/states/all` live endpoint costs 4 credits per call (for a full-world request) regardless of how many aircraft are returned, making it scale-free.

---

## Architecture

```
lhlogging/
├── app/                            # Core application
│   ├── lhlogging/
│   │   ├── config.py               # Environment-based configuration
│   │   ├── db.py                   # PostgreSQL operations & upserts
│   │   ├── opensky.py              # OpenSky API client (OAuth2, retry, rate limiting)
│   │   ├── opensky_fleet.py        # Aircraft database CSV downloader
│   │   ├── planespotters.py        # Planespotters API client (fleet type enrichment)
│   │   ├── state_poller.py         # Every 2 min — snapshots live positions
│   │   ├── flight_detector.py      # Every 30 min — infers flights from positions
│   │   ├── fleet_discovery.py      # Every 30 min — discovers new aircraft via DLH callsigns
│   │   ├── positions_cleanup.py    # Daily — deletes old position snapshots
│   │   ├── fleet_refresh.py        # Weekly — updates type data, retires decommissioned aircraft
│   │   ├── route_enrichment.py     # Every 30 min — recovers dep/arr from callsign→route reference
│   │   ├── group_timetable.py      # Every four weeks — which group airline flies where, per season
│   │   └── utils.py                # Logging, retry decorator, rate limiter
│   ├── tools/
│   │   ├── load_airports.py        # One-off: populates airports table from OurAirports
│   │   ├── seed_flight_routes.py   # Builds callsign→route reference (consensus + curated)
│   │   ├── backfill_routes.py      # One-off: enriches all history from flight_routes
│   │   ├── eval_flightaware.py     # FlightAware AeroAPI evaluation + fleet rebuild tool
│   │   └── review.py               # SSH-based review tool for flagged aircraft and flights
│   ├── crontab                     # Cron schedule (runs inside Docker)
│   ├── Dockerfile
│   └── requirements.txt
├── dashboard/                      # Monitoring UI + fleet-catching pages
│   ├── app.py                      # Flask app: / (monitor), /book, /schedule, /insights, /fleet
│   ├── chassis.py, chassis.html    # The page every route is built on (Faceplate's chassis: top bar, lead, sections, footer)
│   ├── group_network.py, places.json   # /book's Network tab: the group's routes by city; what each city is called and where it lies
│   ├── leg_stats.py                # Descriptive statistics over the leg layer (/insights, /airframe)
│   ├── monitor_stats.py            # The monitor: the collector's plan vs. its runs, hubs, fleet use
│   ├── photos.py                   # Airframe photos: one Wikimedia Commons photo per tail, kept in the `photos` volume
│   ├── static/                     # One stylesheet and one script per page, the shared ones (app.css, page.js, figure.*, flight.js), the project glyph
│   ├── dist/, fonts/, fonts.css, bin/  # Faceplate v3.0.0, vendored verbatim (see "Design system")
│   ├── Dockerfile
│   └── requirements.txt
├── db/
│   └── init/
│       ├── 001_schema.sql          # PostgreSQL schema (auto-applied on first run)
│       ├── 002_airports_and_positions.sql  # Airports table + indexes migration
│       ├── 003_flights_needs_review.sql    # needs_review flag for flights and aircraft
│       ├── 004_flight_routes.sql           # callsign→route reference table
│       └── 005_airports_type.sql           # airport size class (hub-preference lookup)
├── docker-compose.yml              # Three services: db, app, dashboard
└── .github/
    └── workflows/
        └── deploy.yml              # Push to main → auto-deploy via SSH
```

### Database Schema

| Table | Purpose |
|---|---|
| **aircraft** | Fleet registry — ICAO24, registration, type, active status, `needs_review` flag |
| **positions** | 2-minute position snapshots — lat/lon, altitude, on_ground, callsign |
| **flights** | Route log — airports, callsign, timestamps, auto-calculated duration, `needs_review` flag |
| **airports** | Static airport lookup — ICAO code, lat/lon (from OurAirports) |
| **fis_legs** | One row per scheduled flight from the FIS looks — operated (truth) tail, latest/first published tail, change timeline, the layout the flight is sold with; rebuilt by the collector after every run |
| **airframe_cabin** | Cabin history per tail — each distinct seat layout / Allegris / FIS sub-type and when it was seen |
| **group_routes** | Which airline of the Lufthansa Group flies where — flights a week, aircraft and flight numbers per timetable season, airline, hub and destination |
| **batch_runs** | Audit trail — every job run with stats and error details |

Key design decisions:
- **Pending flights** — flights are inserted when a departure is detected with `arrival_airport_icao = NULL`, then updated when the aircraft lands. Handles flights of any duration.
- **Upsert on `(icao24, first_seen)`** — re-detecting an already-logged flight safely updates arrival info without creating duplicates.
- **Generated columns** — `flight_date` and `duration_minutes` are computed automatically from timestamps.
- **30-day position retention** — snapshots are cleaned up daily; only the derived `flights` records are kept permanently.
- **`needs_review` flags** — flights with dep == arr and aircraft with missing type/registration are flagged for manual review. Flagged records are excluded from all dashboard statistics but remain queryable for correction via the [review tool](#review-tool).

---

## Quick Start

### 1. Clone & configure

```bash
git clone git@github.com:ChristopherBiel/lhlogging.git && cd lhlogging
cp .env.example .env
# Edit .env with your credentials:
#   - POSTGRES_USER / POSTGRES_PASSWORD
#   - OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET (from opensky-network.org account settings)
```

### 2. Launch

```bash
docker compose up -d
```

This starts three containers:
- **db** — PostgreSQL 16 (schema auto-initialized from `db/init/`)
- **app** — Python 3.12 with cron for scheduled jobs
- **dashboard** — Flask app on port 8080

### 3. Load airport data (one-off)

```bash
docker compose exec app python tools/load_airports.py
```

This populates the `airports` table (~6,000 large/medium airports) used for identifying departure and arrival airports from lat/lon coordinates.

### 4. Verify

```bash
# Check services are healthy
docker compose ps

# Watch the state poller in action
docker compose logs -f app

# Open dashboard
open http://localhost:8080
```

The first state poller run happens within 2 minutes of startup. The first flight detections appear within 30 minutes (after enough position history has accumulated).

---

## Configuration

All settings are environment variables (via `.env`):

| Variable | Default | Description |
|---|---|---|
| `OPENSKY_CLIENT_ID` | *(required)* | OAuth2 client ID |
| `OPENSKY_CLIENT_SECRET` | *(required)* | OAuth2 client secret |
| `POSTGRES_USER` | *(required)* | Database user |
| `POSTGRES_PASSWORD` | *(required)* | Database password |
| `TRACK_AIRCRAFT_TYPES` | *(empty = all)* | Comma-separated ICAO type codes to filter (e.g. `A388,B748`) |
| `FLIGHT_DETECT_LOOKBACK_MINUTES` | `60` | How far back the detector scans for new departures (recommended: `90`) |
| `LANDING_VELOCITY_THRESHOLD_MS` | `30.0` | Velocity fallback: below this (m/s) + altitude threshold = on ground |
| `LANDING_ALTITUDE_THRESHOLD_M` | `300.0` | Altitude fallback: below this (m) + velocity threshold = on ground |
| `MISSED_DEPARTURE_ALTITUDE_M` | `3000.0` | High-confidence inferred departure if aircraft below this altitude |
| `MISSED_DEPARTURE_DISTANCE_KM` | `100.0` | High-confidence inferred departure if within this distance of last arrival |
| `MISSED_DEPARTURE_MAX_GAP_H` | `48` | Max hours since last landing to infer departure from that airport |
| `POSITIONS_RETENTION_DAYS` | `30` | How long position snapshots are kept |
| `AIRPORT_LOOKUP_RADIUS_KM` | `50.0` | Max distance for nearest-airport matching |
| `OPENSKY_REQUEST_DELAY_S` | `2.0` | Delay between API calls |
| `OPENSKY_RATELIMIT_BACKOFF_S` | `60` | Sleep time on HTTP 429 |
| `FLIGHTAWARE_API_KEY` | *(optional)* | For `tools/eval_flightaware.py` — fleet evaluation and rebuild |
| `AERODATABOX_KEY` | *(optional)* | For the group timetable behind `/book`'s Network tab; the free plan is enough. Without it nothing is asked and what is loaded stays |
| `LOG_LEVEL` | `INFO` | Logging verbosity |

### Tracking Subsets

To track only specific aircraft types, set `TRACK_AIRCRAFT_TYPES`:

```bash
# Only A380s and 747-8s
TRACK_AIRCRAFT_TYPES=A388,B748

# All widebodies
TRACK_AIRCRAFT_TYPES=A332,A333,A343,A345,A346,A359,A35K,A388,B744,B748,B788,B789

# Everything (default)
TRACK_AIRCRAFT_TYPES=
```

---

## Scheduled Jobs

| Job | Schedule | What it does |
|---|---|---|
| **State Poller** | Every 2 min | Fetches `/states/all`, stores position snapshots for the LH fleet |
| **Flight Detector** | Every 30 min (at :15 and :45) | Detects flights from ground/air transitions (with velocity+altitude fallback), closes pending arrivals, auto-closes stale flights (>24h), infers missed departures for airborne aircraft with no open flight |
| **Route Enrichment** | Every 30 min (at :20 and :50) | Recovers missing/UNKN dep/arr (and clears `needs_review`) for recent flights from the `flight_routes` callsign→route reference; normalises EDFE→EDDF |
| **Fleet Discovery** | Every 30 min (at :00 and :30) | Discovers new aircraft via live DLH callsign matching (OpenSky + Planespotters) |
| **Positions Cleanup** | Daily at 04:00 UTC | Deletes position snapshots older than `POSITIONS_RETENTION_DAYS` |
| **Fleet Refresh** | Mondays at 02:00 UTC | Updates type data for existing fleet, retires decommissioned aircraft. Does **not** add new aircraft (that's fleet_discovery's job) |
| **Flight-Routes Seed** | Mondays at 02:30 UTC | Rebuilds the `flight_routes` callsign→route reference from a consensus of clean flights (plus curated overrides) |
| **Flight-Status Fetch** | Every hour at :07, Europe/Berlin ([read plan](docs/flightstatus_schedule.md)) | Asks the public Lufthansa FIS feed for what has fallen due in the read plan (`flightstatus/plan.py`): the long-haul fleet pool by pool — since 2026-11-07 the 747-8 and A380 only: to D+9 (every 6 h at D+1…D+3), each flight 12 h and 3 h before it leaves a hub, the watched tails every 6 h — the most valuable first, while the feed answers, ~390 lookups a day (the A350 and 787 are not read: their pools are off). Records assigned tail, route, scheduled times, and the airframe's previous flight into `flight_status_observations` (see below) |
| **Timetable Census** | Daily at 08:40, Europe/Berlin | Asks the feed for a sixth of the long-haul flight numbers (LH400–799) the catalog does not sweep, eight days ahead, so a flight new to the timetable is found before it flies |
| **Group Timetable** | Daily at 04:40 UTC, mostly finds nothing due | Counts which group airline flies where, for this timetable season and the next, every four weeks (see [the group's network](#the-groups-network)) |

---

## Flight-Status Collector

A separate `flightstatus` service (its own image — it needs a real browser)
captures the **planned airframe→route assignments** ahead of time, which the
ADS-B pipeline can only observe after the fact.

- **Source:** `https://www.lufthansa.com/service/api/fis/byflightnumber?flightNumber=LH716&date=YYYY-MM-DD`.
  Unlike the official Lufthansa Open API (which returns only the 3-letter
  aircraft *type*), this feed includes the **registration (tail)** and the
  aircraft's **previous flight** — enough to chain an airframe's rotation.
- **Bot protection:** the endpoint sits behind Cloudflare's bot check. `curl`
  and headless browsers are refused; a *real headed* Chromium gets answers
  while its session is on the check page (about two minutes), so the service
  runs Playwright headed under Xvfb, and waits when the page comes without the
  check (`flightstatus/door.py`). Requests are paced gently (5–10 s), one run at
  a time (flock) — an hourly run of ~30 lookups takes about five minutes.
- **Storage:** every pass appends a row per `(run, flight_date, flight_number)`,
  so **reassignments are preserved as a time series** — ordering a flight's rows
  by `observed_at` shows the plan firm up or swap. Full per-flight payload kept
  in `raw` JSONB.
- **Run modes** — `--dry-run` on any of them prints the planned lookups by lead
  offset without touching the browser or the DB:

  | mode | what it does | ~lookups |
  |---|---|---|
  | `--due` | the read plan, the crontab's run: what has fallen due since the last run, most valuable first, until the next run is due; an outbound through its return leg; the catalog's upkeep once a day | ~16 (a backlog: as many as the feed answers) |
  | *(none)* | near sweep, D-2…D+2 — owns discovery, pairing, catalog lifecycle, `previousFlight` chaining, coverage audit (the passes below ran until 2026-10-31; by hand now) | 400–470 |
  | `--far` | far pass, D+3 for every number, D+4 for the deep and wide tiers, the deep tier's D+1/D+2 first; read-only against the catalog | ~310 |
  | `--watch H` | re-check only flights departing within the next H hours | 5–50 |
  | `--pulse` | re-check only the deep tier at D+1/D+2, several times a day (at 22:00 also its D+5…D+9, and the 787/A350 flight days of D+5…D+8 not asked for yet) | ~66 (~315) |
  | `--census` | a sixth of the long-haul numbers outside the catalog, at D+8 (`--census-all`: the whole block) | ~47 |
  | `--flight LH716 --date …` | ad-hoc single lookup, prints JSON (`tools/fis_lookup.sh`) | 1 |
  | `--audit` | print the fleet-continuity coverage audit, no browser | 0 |

- **Pools:** tails swap almost only within their pool (747-8, A380, A350
  Allegris, 787, A350 Munich, A350 Frankfurt), so the plan reads a pool
  completely or not at all, at its pool's level (since 2026-11-07 only the
  747-8 and the A380: the feed lets too few lookups through for the rest); a flight number's pools come
  from who flew it in the last two weeks (the feed and ADS-B). The flown tail
  comes from ADS-B (callsign `DLH<number>`; `fis_legs.truth_status` `ADSB`),
  from the feed where ADS-B did not see it. See
  [docs/flightstatus_schedule.md](docs/flightstatus_schedule.md) for the
  measurements behind the plan and its budget, and `tools/plan_preview.py`
  (Python 3.10+) for what the next run would read, on production rows.
- **Config:** the read plan: `FIS_POOLS` (empty: levels and days as in
  `plan.POOLS`, the 747-8 and A380 only; `a350-allegris=near:9,b787=near:4,a350-muc=near:4`
  reads the A350 and 787 again as until 2026-11-07, and the pages need their types back,
  `_SCHEDULE_TYPES` and `_INSIGHT_FAMILIES` in `dashboard/app.py`), `FIS_WATCH_TAILS`
  (`D-AIMH,D-ABYN,D-AIXL,D-ABPU`; a tail whose pool is off is not read), `FIS_WATCH_LIVERIES`
  (1: also every widebody shown in a special livery), `FIS_DUE_MAX` (0: no cap, a run
  reads until the next is due; 150 a run until 2026-11-07). The passes:
  `FIS_SEED_TYPES` (default `B748,A388,B788,B789,B78X,A359,A35K`),
  `FIS_LOOKAHEAD_DAYS` (2), `FIS_BACKFILL_DAYS` (2), `FIS_FAR_MIN_DAYS`/`MAX_DAYS`
  (3/3), `FIS_FAR_DEEP_MAX_DAYS` (4), `FIS_DEEP_TYPES`, `FIS_PULSE_OFFSETS`
  (`1,2`; the 22:00 pulse adds `5..9` as the horizon probe), `FIS_TIMETABLE_OFFSETS`
  (empty; `5,6,7,8` on the 22:00 pulse: one look at each 787/A350 flight day out there, for the
  timetable, at most `FIS_TIMETABLE_MAX` (160) a run), `FIS_CENSUS_BLOCK` (`400-799`),
  `FIS_CENSUS_CYCLE_DAYS` (6), `FIS_CENSUS_OFFSET` (8), `FIS_DEEP_LOOKAHEAD_BONUS` (1),
  `FIS_SEED_LOOKBACK_DAYS` (2), `FIS_MAX_LOOKUPS` (700), `FIS_SESSION_LOOKUPS` (80),
  `FIS_REQUEST_DELAY_MIN_S`/`MAX_S`, `FIS_BLOCK_BACKOFF_S`, `FIS_MAX_CONSECUTIVE_BLOCKS`
  (10: a run stops after that many blocked lookups in a row, logged as status `blocked`, so a
  blocked run frees the lock for the next slot instead of crawling on for hours), `FIS_DOOR_TRIES`
  (3), `FIS_DOOR_WAIT_MIN` (0; 15 in the crontab) and `FIS_DOOR_MARGIN_MIN` (3: when that many
  sessions in a row open without the bot check and are refused, a scheduled run waits and tries
  again until shortly before the next slot, `flightstatus/door.py`), `FIS_LEGS_REFRESH_DAYS`
  (3: every run rebuilds `fis_legs` from D-3 on). Dashboard: `BOOK_HORIZON_DAYS`
  (4: furthest day the pages show published tails for), `BOOK_HORIZON_BY_TYPE`
  (`B748=9,A388=9`: the fleets shown further, as far as they are read) and
  `BOOK_HORIZON_ALLEGRIS` (9: an A350 sold with the Allegris cabin); the
  Schedule's gantt keeps `BOOK_HORIZON_DAYS` unless asked for more
  (`/api/schedule?days=9`). Ad-hoc single lookup:
  `docker compose exec flightstatus /app/run_nightly.sh --flight LH716 --date 2026-06-25`
  (set `NIGHTLY_JITTER=0` to skip the start jitter).

---

## Dashboard

The dashboard runs on port **8080**. The `/` monitor says how the site itself
runs; the fleet-catching pages below are driven by the FIS snapshots.

**Kept warm.** A page's data is rebuilt in the background on a timer matched
to how often it changes, and a visit reads the last copy, so no visit waits on
a rebuild (`dashboard/warm.py`, the list at the end of `app.py`):

| Data | Rebuilt every | One rebuild |
|---|---|---|
| Monitor status | 5 min | 1.3 s |
| Monitor figures and totals | 15 min | 1.5 s |
| Schedule | 5 min | 0.3 s |
| Allegris tails, cabin layouts | 1 h | 1.3 s together |
| Insights, per family | 1 h | 0.3–1.1 s |
| Book airport list | 1 day | 2.9 s |

That is about ten minutes of server time a day, whatever the traffic; the
booking model keeps its own warmer (every 9 min), and the Schedule asks it for
a new fit when a tail has changed since the last one. JSON and pages go out
gzipped, and the stylesheets and scripts, versioned by `?v=`, are cached for a
year. `DASHBOARD_REFRESHER=0` turns the background rebuilds off (a request
then rebuilds what is two rounds old), and the walk that keeps the airframe
photos with them.

**`/` — Monitor** (how the site runs, and the big picture of what it logged):
- **Status, in sentences** — when the schedule was last read, how far ahead
  each fleet's plan is known, and any slot of the schedule reader that keeps
  failing, with the flight day only it reads. Below it, the last run of every
  collector. The page asks again every minute; the server rebuilds the block
  every five minutes.
- **Schedule reads by flight day** — every run of the last two days
  against the flight days it read, per fleet group (747-8/A380; the 787/A350 too until 2026-11-07):
  read, failed, planned-but-never-asked, or still planned; with the planned
  reads a day at each distance, and the flights that have a tail right now.
- **Collector runs** — all runs of the
  last 28 days on the clock, as long as they took, and the share of each
  slot's runs that went wrong.
- **Hub departures by time of day** — Frankfurt's and Munich's departures by day
  and quarter-hour over eight weeks, above them a median day's arrival and
  departure waves.
- **Aircraft utilisation** — every active aircraft as flights a
  day against flight hours a day, with each type's median.

The figures are kept bare on this page — a plain title and the plot. What each
one found, its legend, how it was measured and the table behind it fold out
under "How to read this".

The collector's side comes from `batch_runs`, `flight_status_observations` and
`fis_legs`; the two figures on what was flown from the ADS-B `flights` table,
the only source that covers the whole fleet. The queries and the arithmetic
are `dashboard/monitor_stats.py` (unit-tested; its copy of the schedule
reader's plan is checked against `flightstatus/crontab` by the tests), the
figures hand-drawn SVG in `dashboard/static/js/home.js`.
`python3 tools/preview_monitor.py --pull` shows the page locally on the rows
of the production database (read-only), without a database here.

### Fleet-catching pages

Built on the FIS snapshots, these help you *catch* a specific airframe — find
an upcoming flight, see which tail is published on it, and how likely that
assignment is to still hold by departure.

- **`/book` — Catch a Tail.** Opens in **Plan** mode: pick the one tail you
  want to fly, optionally a route (several airports per side) and your dates
  (default the next 14 days), and every candidate flight is ranked by the
  chance *that* tail operates it — from the published tail and its measured
  hold rate as far as the fleet is read (4 days; 9 for the 747-8 and A380,
  where a tail past day 4 is marked *pencilled*), from the fleet's history
  beyond (the timetable projected from recent weeks and from what the feed
  already lists; a projection across a change of timetable says so). Each
  card says what its number rests on; the model and its benchmarks are in
  [docs/booking_model.md](docs/booking_model.md).
  **By tail** lists every leg a registration is published on, with the cabin the
  flight is *sold* with (First/Business seat counts, Allegris marker) and its
  hold probability, and maps where that tail has flown in the last 8 weeks (line
  width = legs; a line opens that route in Plan for the tail). Tails you plan
  for are remembered in your browser only (no accounts) and starred/pinned on
  `/book`, `/schedule` and `/insights`. Deep-linkable:
  `?target=D-ABYN&dep=FRA&arr=EZE&from=…&to=…`, `?reg=D-ABYN`; APIs:
  `/api/book/plan`, `/api/book?reg=`, `/api/book/network`.
- **`/book`, Network** — which airline of the whole Lufthansa Group flies where,
  this timetable season and the next ([below](#the-groups-network)), as a table
  or a map of the same routes. From and To each take cities; a route with
  published tails opens its next flights. Deep-linkable:
  `?network=Tokyo,Seoul` (to), `&dep=Frankfurt` (from), `&view=map`, or
  `?network=` for every city; the links of the former route and location modes
  (`?dep=FRA&arr=HND`, `?loc=KIX`, `?map=net`) still open what they meant. API:
  `/api/book/group`, and `/api/book?dep=`/`?arr=` for the flights.
- **`/airframe/<reg>`** — one tail's profile: its cabin and hard product as
  Lufthansa's feed publishes it (seat counts, Allegris, Wi-Fi, seatback IFE,
  USB power, sub-fleet code, special livery, MSN from the OpenSky database),
  which cabin variant of its fleet it is, the routes where the fleet's First is
  not on sale, its cabin history, whether it is in service (last operated
  leg + last ADS-B position), where it flies (share of each route's legs),
  where it is published next with hold rates, a link to the aeroLOPA seat map
  of its cabin version (chosen by the FIS sub-fleet code, e.g. `38A` = the
  2026 A380 cabin; also in the planner summary and the flight popup), and a
  photo of the tail. The photo comes from Wikimedia Commons: the tail's
  category "<REG> (aircraft)", else a file named after it that also names its
  type. The newest freely licensed outside shot (CC0/BY/BY-SA, ≥1200 px,
  landscape) is kept as Wikimedia's 1280 px copy in the `photos` volume and
  served from here with its credit, so it shows without a click and the
  visitor never contacts Wikimedia (`dashboard/photos.py`: a background walk
  over the active fleet, each tail looked at again weekly; `OVERRIDES` fixes
  a pick by hand). About 96% of the active fleet has one (all 747-8s,
  2026-11-05). A tail without one keeps the click-to-load planespotters.net
  thumbnail (nothing is requested from them before the click).
  Linked from every tail on `/book`, `/schedule`, `/insights` and `/fleet`.
- **`/schedule`** — per-airframe upcoming timeline from the latest snapshot of
  each flight, grouped by tail. The surer it is that a tail flies a planned
  flight, the more solid the bar: dashed under 60%, framed up to 84%, filled
  light from 85%, by the chance the flight's dialog gives
  ([how well that held](docs/booking_model.md#the-schedules-steps-2027-01-01)).
- **`/insights`** — the fleet field guide: one page per family (747-8 and
  A380; the 787 and A350 too until 2026-11-07) of the patterns that make a booking better, from the leg layer
  (the tail FIS reports as having flown each flight) over the same eight weeks
  the booking model reads. Five figures, each a question with its finding
  spelled out, a plot and the table behind it:
  1. *When can I trust a published tail?* — hold rate against hours before
     departure for every fleet shown (95% intervals, the even-share baseline, the
     leads at which it crosses 50% and 80%), and what an hour of waiting buys.
     Where fewer flights were looked at that far out (five days and more only
     since 2026-09-24), the rate is corrected to speak for all of them
     (`docs/booking_model.md`, "Which legs a band speaks for").
  2. *Which flights are the safer bet?* — hold rate per route, outbound against
     return, against the fleet's rate, at 24/48/72 h.
  3. *What does a plane do next?* — every hub turnaround as a strand from the
     arriving flight to the same tail's next departure, on the hub's clock.
  4. *Who flies where?* — flights per tail and route, tails grouped by cabin
     and both sides ordered so sub-fleets show as blocks; First / Allegris
     share per route underneath.
  5. *Is my tail even flying?* — block hours per tail and day, with every
     stretch of three days or more without a flight.

  Above them, what changed lately: tails out of the rotation or back in it,
  new and paused routes, diversions, cancellations. Backward-looking only —
  the predictions live on `/book`. The arithmetic is `dashboard/leg_stats.py`
  (`insights()`, unit-tested); the figures are hand-drawn SVG in
  `dashboard/static/js/insights.js` (no chart library, no third-party request).
- **`/fleet`** — the aircraft database: one row per airframe, drill into a tail's
  ADS-B flight log and route history.

**Seat layout is per flight.** FIS's `seatConfig` describes the flight, not
just the airframe. First is a route product: when a First-equipped aircraft flies
a route without First, the flight is published without a First cabin — a 747-8 on
LH754 to Bengaluru, or standing in for the usual 747-400 on LH780 to Singapore, is
published C88E32M244 (88 Business, no First; whether the 8 seats are then sold as
Business or blocked, the feed doesn't say), and Allegris A350s drop
from F4C38E24M201 to C42E24M201 on some flights. A tail's physical cabin is the
layout it is most often published with; each leg keeps its own sold layout
(`fis_legs.seat_config`, migration 012), which is what the cards, filters and
planner show.

**A flight number can be several legs.** LH568 is FRA–LOS–SSG and LH569
SSG–LOS–FRA every day (LH594/595 FRA–ABV–PHC likewise), and a diversion or
technical stop adds a leg for that day. FIS returns every leg; a leg row is the
whole itinerary — its ends, gate-to-gate time including the stops — with each leg
in `fis_legs.segments` (migration 013). The schedule draws one bar per leg, the
cards say "via LOS", a route search matches a stop (FRA→LOS finds LH568), and the
map draws each leg.

**Map note.** The `/book` world maps are self-hosted: the land/border outline
is inlined in `app.py` (regenerate with `tools/build_book_map.py`) and served
from `/book/world.json`, the airports' positions come from
`dashboard/places.json` (`tools/build_places.py`), and
`static/js/routemap.js` draws both. They deliberately load no third-party map
tiles, so no external service sees a visitor — consistent with the Datenschutz
page. An airport without a known position is listed under the map rather than
dropped, which is the cue to add it to `AIRPORTS` in `tools/build_places.py`.

### The group's network

The rest of the site follows Lufthansa's own 747-8 and A380. The Network tab of
`/book` is wider and coarser: every non-stop route of Lufthansa (City Airlines,
CityLine and Air Dolomiti included), SWISS, Austrian, Brussels Airlines, ITA,
Discover, Edelweiss and Eurowings from the group's hubs Frankfurt, Munich,
Zurich, Vienna, Brussels and Rome. It starts as a matrix of cities against
airlines, flights a week in each cell, or as a map with a line per route; a city
opens its routes with flight numbers, flights a week and aircraft, the two
seasons side by side. A city counts all its airports (Tokyo is Haneda and
Narita), and the search takes cities, airports, codes and countries.

It joins two sources. The timetable says which routes there are and how often
they are flown; Lufthansa's flight feed says which tail flies next, for the 747-8
and the A380 only. Under a route the feed covers, the next flights fold open with
tail, cabin and hold rate; for every other route, and for every other airline of
the group, no tail is known, and the page says so. A route the feed lists but the
counted week did not have is shown as well, without a number of flights.

- **Source.** The airport timetables of [AeroDataBox](https://aerodatabox.com),
  free plan. A season is counted from one ordinary week: the one we are in from
  its last full week *as flown*, the next from a planned week near its middle, as
  far as the plan reaches (half a year). The view says which week it was.
- **Cost.** A week is 84 calls or 168 units; the free plan's 400 a month pay for
  both seasons every four weeks. A load starts only if the units left cover it,
  and one that broke off goes on from the answers it has.
- **Terms.** Single flights may be kept for seven days, computed figures for
  good. So only the counts are stored, the answers are deleted once a season is
  counted, and the view names and links the source. No timetable data belongs in
  this (public) repository.
- **Left out.** Flights that do not touch one of the six hubs (Eurowings from
  Düsseldorf, SWISS from Geneva), the second leg of a flight that goes on from
  its first stop, and the weekdays.

The loader is `app/lhlogging/group_timetable.py`, the tab's data
`dashboard/group_network.py` (both unit-tested on made-up flights), its scripts
`dashboard/static/js/network.js` and `routemap.js`. What a city is called and
where it lies comes from `dashboard/places.json`; regenerate it with
`tools/build_places.py` after correcting a name there.

### Design system

The dashboard is styled with **Faceplate v3.0.0** at the **project level**:
LH·Fleet is something its author builds, so it carries its own name and its own
glyph (an aircraft's tail, `static/icons/lh-fleet.svg`) in the top bar, sage as
the accent, and Christopher Biel's signature in the footer and nowhere else.
Intensity is **04 Field** on every route, the theme is light. (Faceplate's card
for a project app says 02 Tint; 04 is a deliberate trial. The level is one
attribute in `dashboard/chassis.html`, so going back is one edit.)

Every page is the same **chassis**: a sheet of twelve columns with a top bar,
the lead (the page's title and how things stand), numbered sections and the
footer. `dashboard/chassis.html` is that page and `chassis.page()` fills it, so
the top bar, the footer and the intensity are written once. A section that
holds a dense plot is *wide*: its body takes all twelve columns and its label
is a line above it. At 04 every section sits on a field or on the paper, and
neighbours differ, so each section names its field.

The pages are specs in `app.py` (the lead that stands in the page from the
start, and which stylesheets and scripts it loads) listed by route in
`_PAGES`; `static/js/<page>.js` fills the lead and builds the sections. What
the guidelines leave open was decided for this site and lives in `app.css`:

- **Loading and faults** are a status marker (a mono line with a dot) where the
  content would stand; **nothing asked yet / nothing found** is a plain sentence.
- **What a page is steered with** stands in the lead, directly under the
  display line: a switch (Insights' fleets, Book's modes), toggles (the
  Schedule's type squares, which are also its legend), fields (Book's search).
  One place, one height, a white ground and an ink keyline. **Filters** of one
  section among several stand in that section's label line. No cards for either.
- **Prose is opt-in.** A lead carries no explanation; what to do stands as one
  sentence where the result will appear, what the marks mean as a key with the
  result, and how to read a chart in a fold under it.
- **A page that is one chart or one table** (Schedule, Fleet DB) gives its
  section no index and no title, since an index would index nothing and the
  title would repeat the display line; its filters stand in the lead, and the
  lead carries no key figures for their own sake.
- **A page below a top-bar entry** (`/fleet/<icao24>`) marks its parent in the
  bar and carries the way back in the lead's label column.
- **A page's main table** runs its full length with a head that sticks to the
  window; a secondary one scrolls in a region of its own. No boxes.
- **Dialogs** (the flight dialog, the admin's forms) and the plot tooltip are
  the only cards.
- **The Schedule's gantt** is the one thing that leaves the sheet: it runs to
  the window's margins.

| Path | |
|---|---|
| `dashboard/dist/` | the vendored package, verbatim from the tag `v3.0.0`, with `MANIFEST.sha256`. **Never edit** — a modified vendored copy makes the project agree with itself while diverging from the brand |
| `dashboard/fonts.css`, `dashboard/fonts/` | Faceplate's self-hosted Manrope + IBM Plex Mono (`.woff2`, SIL OFL, licences alongside), vendored from the same tag |
| `dashboard/bin/faceplate.mjs` | the checker, vendored from the same tag |
| `dashboard/chassis.html`, `chassis.py` | the page every route is built on |
| `dashboard/static/css/app.css` | what the project adds on every page: wide sections, state markers, key figures, tables, inputs, the dialog |
| `dashboard/static/css/`, `static/js/` | one stylesheet and one script per page; `figure.*` for the pages with figures, `page.js` for the chassis helpers, `flight.js` for the flight dialog |
| `dashboard/static/icons/` | the project glyph, drawn to Faceplate's icon spec |

`/faceplate/<file>` serves only what the pages link (the two stylesheets,
`fonts.css` and the four font files); the rest of the package — LaTeX, KiCad,
the logo set — stays in the tree and is not handed out.

The stylesheets and the chassis live in real `.css` / `.html` files rather than
inline in `app.py` because `faceplate check` only reads `.css` / `.html` /
`.svg` — embedded in Python they would be invisible to it and the gate would
pass vacuously.

Fonts are self-hosted rather than loaded from the Google Fonts CDN, which sends
visitor IPs to Google; a Munich court held in 2022 that this needs consent, and
this app publishes a German Impressum and Datenschutzerklärung. Same reasoning as
the map: no third-party request on any page.

Every colour, size, stroke and spacing value resolves to an `--fp-*` token, the
palette and type scale are treated as closed sets, and `border-radius` is `0`
everywhere. Plots are open, not boxed: the baseline is the only axis line, and
a matrix is held by four registration marks.

```bash
cd dashboard && npm run check          # or: node bin/faceplate.mjs check . --strict
python3 tools/preview_site.py          # every page from this checkout, on the live site's data (read-only)
```

`tools/preview_site.py` serves the pages as the dashboard builds them and
passes their `/api/…` requests on to the live site, so a changed page shows
with real rows before a push deploys it; `?intensity=02` turns Faceplate's dial
for review. (`preview_monitor.py` and `preview_insights.py` compute their
payload locally instead, so they also show a changed query.)

Nothing to install. The upstream repo is private, so the checker itself is
vendored at `dashboard/bin/faceplate.mjs`; it reads its values from the
checksummed `dist/tokens.json`, so the brand stays pinned even though the tool
is a plain copy. To move to another Faceplate release, replace `dist/`, `bin/`,
`fonts.css` and `fonts/` together, from its tag:

```bash
git -C <faceplate checkout> archive vX.Y.Z dist bin/faceplate.mjs fonts fonts.css | tar -x -C dashboard
```

CI runs the check in strict mode on every push and pull request
(`.github/workflows/faceplate.yml`). It reports unknown tokens, off-palette
colour, rounded corners, non-Faceplate fonts, off-scale spacing, universal
resets that would zero `.fp-*` padding, an intensity that does not exist or
differs between pages, icons off the spec, and a vendored copy whose checksums
no longer match.

---

## Local Data Analysis

Offline tooling for digging into the real data with plain Python (no DB or extra
deps). `tools/pull_data.sh` pulls a fresh flights snapshot from the production DB
into `tmp/flights_export.csv` (gitignored); the analysis scripts read that file.

Configure the pull once via a gitignored `.env.local` in the repo root:

```bash
# .env.local
LHLOGGING_SSH=user@your-server         # ssh host/alias
LHLOGGING_REMOTE_DIR=/path/to/lhlogging # server project dir (has docker-compose.yml)
# LHLOGGING_DB_USER / LHLOGGING_DB_NAME  # optional, default: lhlogging
```

Then:

```bash
./tools/pull_data.sh                              # refresh tmp/flights_export.csv

python3 tools/analyze_rotation.py                 # rotation model + backtest (default D-ABYN)
python3 tools/analyze_rotation.py --reg D-ABYO --targets RJTT,SAEZ,FAOR
python3 tools/data_quality_report.py --type B748  # UNKN/EDFE/needs_review + callsign-resolution
python3 tools/explore_fleet.py --reg D-ABYN       # one tail's flight log + route mix
python3 tools/explore_fleet.py --route EDDF-FAOR  # who flies a route, and when
```

Routes are resolved through the same callsign reference the dashboard uses, so legs
the detector left as `UNKN` still show their real destination. `tools/_lhdata.py`
holds the shared loader/route logic.

---

## Deployment

Pushing to `main` triggers automatic deployment via GitHub Actions:

```
Push to main → SSH to production → git pull → docker compose up -d --build
```

Required GitHub secrets:
- `DEPLOY_HOST` — server IP/hostname
- `DEPLOY_USER` — SSH username
- `DEPLOY_SSH_KEY` — private SSH key
- `DEPLOY_PATH` — path to the repo on the server

### First-time setup on a new server

After the initial `docker compose up -d`, run the airport loader once:

```bash
docker compose exec app python tools/load_airports.py
```

### Migrating an existing deployment

Apply any new schema migrations manually before deploying the new image:

```bash
# Airports & positions (if not already applied)
ssh user@your-server "docker exec -i lhlogging-db-1 psql -U your_db_user -d lhlogging" \
  < db/init/002_airports_and_positions.sql

# needs_review flags for flights and aircraft
ssh user@your-server "docker exec -i lhlogging-db-1 psql -U your_db_user -d lhlogging" \
  < db/init/003_flights_needs_review.sql

# callsign→route reference table + airport size class
ssh user@your-server "docker exec -i lhlogging-db-1 psql -U your_db_user -d lhlogging" \
  < db/init/004_flight_routes.sql
ssh user@your-server "docker exec -i lhlogging-db-1 psql -U your_db_user -d lhlogging" \
  < db/init/005_airports_type.sql
```

Then deploy. The 003 migration also auto-flags existing aircraft that have missing type data or placeholder registrations.

The app degrades gracefully if `004`/`005` haven't been applied yet — the nearest-airport
lookup falls back to its plain form, route enrichment skips itself, and the dashboard's
747-8 page falls back to raw dep/arr — so deploy order isn't critical. Apply the migrations
to *enable* the features, then populate the new tables and backfill history (dry-run first
to preview the row counts):

```bash
# reload airports so the `type` column is populated (enables hub-preference lookup)
docker compose exec app python tools/load_airports.py

# build the callsign→route reference, then backfill all history
docker compose exec app python -m tools.seed_flight_routes --apply
docker compose exec app python -m tools.backfill_routes            # dry-run preview
docker compose exec app python -m tools.backfill_routes --apply    # apply
```

**Leg layer (`010`, `012`, `013`) and serial numbers (`011`).** All are additive; the code
checks for them and works without. Create the tables/columns and backfill the leg layer
once from all observations (again after `012` and `013`, so history gets each flight's sold
layout and the legs of multi-leg flights);
after that every collector run refreshes the recent window on its own. `011` is filled by
the next weekly fleet refresh (or run `docker compose exec app python -m lhlogging.fleet_refresh`):

```bash
for m in 010_fis_legs 011_aircraft_serial 012_fis_legs_cabin 013_fis_legs_segments; do
  ssh user@your-server "docker exec -i lhlogging-db-1 psql -U your_db_user -d lhlogging" \
    < db/init/$m.sql
done
docker compose exec flightstatus python fetch_flightstatus.py --rebuild-legs
```

**Group timetable (`014`).** One new table; until it is there the Network tab says
that the timetable is not loaded yet and lists the routes with published tails.
With `AERODATABOX_KEY` in the server's `.env` the next morning's job fills it, if
the month still has the 336 units for both seasons. Routes counted at a desk can
be copied in instead:

```bash
ssh user@your-server "docker exec -i lhlogging-db-1 psql -U your_db_user -d lhlogging" \
  < db/init/014_group_routes.sql

(cd app && AERODATABOX_KEY=… python3 -m lhlogging.group_timetable --season S27 \
  --cache ../tmp/aerodatabox --csv ../tmp/group_routes_S27.csv)
ssh user@your-server "docker exec -i lhlogging-db-1 psql -U your_db_user -d lhlogging -c \
  'COPY group_routes (season, basis, week_start, airline, hub, dest, flights, flight_numbers, aircraft, loaded_at) FROM STDIN CSV HEADER'" \
  < tmp/group_routes_S27.csv
```

Delete `tmp/aerodatabox` afterwards: the provider allows its answers to be kept for
seven days.

---

## Fleet Management

The fleet is managed through two complementary mechanisms:

- **Fleet Discovery** (every 30 min) — the sole path for adding new aircraft. Monitors live ADS-B data for DLH callsigns, discovers unknown aircraft, and enriches them via OpenSky CSV and Planespotters. Aircraft with missing type or placeholder registrations are auto-flagged `needs_review` for manual correction.
- **Fleet Refresh** (weekly) — updates type/subtype data for existing aircraft and retires those no longer in the OpenSky registry. Does **not** add new aircraft to prevent database bloat from the OpenSky CSV's broad registration-prefix matching. Clears the `needs_review` flag when enrichment fills in missing data.

**Why this separation matters:** The OpenSky CSV contains ~900+ aircraft matching `operatoricao=DLH` or `D-A*` registration prefix (including non-LH carriers like Condor, Eurowings). Allowing fleet_refresh to add aircraft would re-bloat the database. Fleet discovery uses callsign-based confirmation to ensure only genuine LH mainline aircraft are tracked.

### FlightAware AeroAPI Tool

The `tools/eval_flightaware.py` script uses the FlightAware AeroAPI (requires `FLIGHTAWARE_API_KEY` in `.env`) for fleet evaluation and one-off database rebuilds:

```bash
# Evaluate: compare FA data against current DB
docker compose exec app python tools/eval_flightaware.py

# Rebuild: truncate DB and seed with FA-confirmed D-A* aircraft
docker compose exec app python tools/eval_flightaware.py --rebuild-db

# Update: fill missing types and reactivate aircraft
docker compose exec app python tools/eval_flightaware.py --update-db
```

The rebuild mode cross-references FlightAware (source of truth for in-service aircraft) with the OpenSky CSV (source of ICAO24 hex codes needed for ADS-B tracking). Aircraft confirmed by FA but missing from the CSV are picked up by fleet_discovery within hours.

**Cost:** $10/month free credit as an ADS-B data contributor. A single evaluation run uses ~15 pages (~$0.75 estimated, though actual billing has shown $0.00).

---

## Credit Budget

| | Per call | Daily calls | Daily cost |
|---|---|---|---|
| State poller | 4 credits | 720 (every 2 min) | **~2,880 credits** |
| Fleet discovery | 1 credit | 48 (every 30 min) | **~48 credits** |
| Fleet refresh | ~free (CSV download) | 1/week | **~0** |
| **Total** | | | **~2,928 credits/day** |

This uses **~73%** of the 4,000 credit daily budget, leaving headroom for retries and rate-limit recovery.

---

## Review Tool

Aircraft and flights that need manual attention are flagged with `needs_review = TRUE` in the database. This happens automatically when:

- **Flights:** the detected departure and arrival airport are the same (dep == arr), indicating the system likely merged two separate flights
- **Aircraft:** the type is missing or the registration is a placeholder (hex code used as registration)

Flagged records are excluded from all dashboard statistics but remain visible in detail views. To correct them, use the markdown-based review tool via SSH — no web login required.

### Workflow

```bash
# 1. SSH into the VPS and export the review queue
docker exec -it <app-container> python -m tools.review export

# 2. Edit the generated markdown file
docker exec -it <app-container> nano /var/log/lhlogging/review.md

# 3. Apply your changes back to the database
docker exec -it <app-container> python -m tools.review apply
```

You can also specify a custom file path with `--file /path/to/review.md`.

### Review file format

The exported file looks like this:

```markdown
# Review Queue

Exported: 2026-03-14 15:30 UTC

Actions:
  PENDING  — skip, keep flagged (default)
  UPDATE   — apply your edits to the database and clear the flag
  DISMISS  — clear the flag without changing any data

## Aircraft

### 3c4a52

- action: PENDING
- registration: 3C4A52
- type:
- subtype:

## Flights

### flight-1234

- action: PENDING
- icao24: 3c4a52
- registration: D-AIMC
- callsign: DLH438
- dep: EDDF
- arr: EDDF
- time: 2026-03-14 08:12 — 2026-03-14 08:45 (33min)
```

To correct an aircraft, look it up on FlightRadar24, fill in the details, and change the action:

```markdown
- action: UPDATE
- registration: D-AXYZ
- type: A320
- subtype: A320-214
```

To accept a flight or aircraft as-is (just clear the flag without editing), change the action to `DISMISS`. Entries left as `PENDING` are skipped and will appear again on the next export.

---

<div align="center">

*Flight data provided by [The OpenSky Network](https://opensky-network.org/).*

[![Last Commit](https://img.shields.io/github/last-commit/ChristopherBiel/lhlogging?label=last%20commit)](https://github.com/ChristopherBiel/lhlogging/commits/main)

</div>
