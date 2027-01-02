"""
Group timetable: which airline of the Lufthansa Group flies where, how often and
with what, per timetable season. Feeds the Network view on /book.

Source: AeroDataBox (https://aerodatabox.com), free plan: 400 units a month, one
call a second; half a day of one airport costs 2 units, departures and arrivals
together. A season is read from ONE ordinary week at the group's six hubs,
6 x 7 x 2 calls = 168 units:

  * the season we are in: its last full ordinary week, as flown
  * the season to come, and a new one's first six weeks: a planned week, as near
    to the season's middle as the plan reaches

and refreshed every four weeks. The job runs daily but mostly finds nothing due;
a load that breaks off goes on the next day from the answers it already has.

What stays is counted per route: flights a week, aircraft, flight numbers. The
provider's terms allow raw answers for seven days at most and computed figures for
good, and the page has to name them. So no single flight is stored, and the
answers are deleted as soon as their season is counted.

Usage:
    python -m lhlogging.group_timetable                     # load what is due
    python -m lhlogging.group_timetable --dry-run           # only say what is due
    python -m lhlogging.group_timetable --season S27 --cache DIR --csv FILE
                                # one season to a file instead of the database

Plain Python down to main(): the tests run without the database driver.
"""
import argparse
import csv
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import NamedTuple, Optional

HUBS = ("FRA", "MUC", "ZRH", "VIE", "BRU", "FCO")
# the source's airline code -> the airline a ticket is sold by: City Airlines,
# CityLine and Air Dolomiti fly Lufthansa's own flight numbers
AIRLINES = {"LH": "LH", "VL": "LH", "CL": "LH", "EN": "LH", "LX": "LX", "OS": "OS",
            "SN": "SN", "AZ": "AZ", "WK": "WK", "4Y": "4Y", "EW": "EW"}
# airports the source at times gives no code for, under a spelling of its own
SPELLINGS = {"deli": "DEL", "florence": "FLR", "kittilya": "KTT", "lametsiya-terme": "SUF"}

HOST = "aerodatabox.p.rapidapi.com"
UNITS_PER_CALL = 2
PAUSE_S = 1.2          # the free plan: one call a second
HALVES = (("am", "00:00", "11:59"), ("pm", "12:00", "23:59"))  # 12 hours a call at most
KEEP_RAW_DAYS = 7      # the provider's limit for its answers
REFRESH_DAYS = 28
# How far ahead the plan is filled in. SWISS ends about 186 days out (2027-01-01);
# others reach further, but a week that only some airlines have would mislead.
REACH_DAYS = 180
# The plan stands for its season best away from both ends and from holidays
MIDDLE = {"S": (6, 10), "W": (1, 20)}
# Before this the plan says more than a flown week: some routes start weeks late
# (Austrian to Seoul on 3 May 2027, five weeks into the summer)
SETTLE_DAYS = 42
# A new count this much smaller than the last one is an outage, not a timetable
SHRINK_LIMIT = 0.6

COLUMNS = ("season", "basis", "week_start", "airline", "hub", "dest", "flights",
           "flight_numbers", "aircraft", "loaded_at")


class Refused(Exception):
    """The provider did not answer with a timetable."""


# ── seasons and the week that stands for one ────────────────────────────────
class Season(NamedTuple):
    code: str    # 'S27', 'W26' (the year it begins in)
    start: date  # a Sunday
    end: date    # a Saturday


def _last_sunday(year: int, month: int) -> date:
    d = date(year, month, 31)
    return d - timedelta(days=(d.weekday() + 1) % 7)


def season_at(day: date) -> Season:
    """The timetable season of a day: summer runs from the last Sunday of March,
    winter from the last Sunday of October."""
    summer, winter = _last_sunday(day.year, 3), _last_sunday(day.year, 10)
    if summer <= day < winter:
        return Season(f"S{day.year % 100:02d}", summer, winter - timedelta(days=1))
    year = day.year if day >= winter else day.year - 1
    return Season(f"W{year % 100:02d}", _last_sunday(year, 10), _last_sunday(year + 1, 3) - timedelta(days=1))


def season_after(season: Season) -> Season:
    return season_at(season.end + timedelta(days=1))


def _ordinary_weeks(season: Season) -> list[date]:
    """The Mondays of the season's full weeks, those around Christmas left out."""
    monday = season.start + timedelta(days=(7 - season.start.weekday()) % 7)
    out = []
    while monday + timedelta(days=6) <= season.end:
        days = [monday + timedelta(days=i) for i in range(7)]
        if not any((d.month, d.day) >= (12, 20) or (d.month, d.day) <= (1, 6) for d in days):
            out.append(monday)
        monday += timedelta(days=7)
    return out


def sample_week(season: Season, today: date) -> Optional[tuple[date, str]]:
    """The Monday of the week that stands for a season and what it is ('flown' or
    'planned'); None while the plan does not reach into the season."""
    weeks = _ordinary_weeks(season)
    flown = [m for m in weeks if season.start + timedelta(days=SETTLE_DAYS) <= m <= today - timedelta(days=7)]
    if flown:
        return flown[-1], "flown"
    ahead = [m for m in weeks if today < m and m + timedelta(days=6) <= today + timedelta(days=REACH_DAYS)]
    if not ahead:
        return None
    middle = date(season.start.year + (season.code[0] == "W"), *MIDDLE[season.code[0]])
    return min(ahead, key=lambda m: abs(m + timedelta(days=3) - middle)), "planned"


# ── from answers to routes ──────────────────────────────────────────────────
# The source's odd names for a type; the sharklets of an A320 are not one
NAMES = {"A380-800": "A380", "A320-200": "A320", "A321-200": "A321", "A319-100": "A319", "BCS1": "A220-100",
         "BCS3": "A220-300", "W38": "737 MAX 8", "E190-100": "E190", "E195-200": "E195"}
# Flown answers often carry just the family, or a variant of the 1970s ('747-200'
# for a 747-8). Another row of the same aircraft or route tells which one it is;
# where none does, what the airline flies.
FAMILIES = ("A220", "A330", "A340", "A350", "737", "747", "767", "777", "787")
FLEET = {("LX", "777"): "777-300ER", ("LX", "A340"): "A340-300", ("OS", "777-200"): "777-200ER"}


def short_model(name: Optional[str]) -> Optional[str]:
    """'Airbus A320 (Sharklets)' -> 'A320', 'Boeing 777-300ER' -> '777-300ER'."""
    s = re.sub(r"\s*\(.*?\)", "", name or "").strip()
    s = re.sub(r"^(Airbus|Boeing|Bombardier|De Havilland Canada|ATR)\s+", "", s)
    s = re.sub(r"^(Embraer\s+)?(ERJ?-?|E-?)?(?=1[79]\d)", "E", s, flags=re.I)
    s = re.sub(r"\s*NEO$", "neo", s, flags=re.I)
    return NAMES.get(s, s) or None


def _jumbo(model: Optional[str], reg: Optional[str]) -> Optional[str]:
    """Lufthansa's two 747s, which the source mixes up: D-ABY. is the 747-8."""
    if model and model.startswith("747") and reg and reg.startswith("D-AB"):
        return "747-8" if reg.startswith("D-ABY") else "747-400"
    return model


def _best(labels: Counter) -> Optional[str]:
    """The name that says most: the commonest one, a mere family only for want of better."""
    exact = Counter({m: n for m, n in labels.items() if m not in FAMILIES})
    return (exact or labels).most_common(1)[0][0] if labels else None


class Flight(NamedTuple):
    hub: str
    way: str        # 'out' of the hub or 'in'
    day: str        # at the hub
    airline: str    # as sold
    number: str
    other: str      # the airport at the other end
    model: Optional[str]
    reg: Optional[str]


def flights(answers) -> tuple[list[Flight], Counter]:
    """The group's own passenger flights in `answers` ([(hub, answer), ...]), each
    once, and the rows left out because their other airport is not known.

    A row may carry a radio callsign ('LH 7V') instead of a flight number: the
    same flight stands there a second time under its number, so those go. One may
    have no airline code: in a plan Discover's 4Y is "Flight Alaska", which had it
    before, so the number tells. And one may name only a city: it gets the airport
    the same flight number has on other days, else the one of that name the airline
    flies to most."""
    rows, by_number, by_name = [], defaultdict(Counter), defaultdict(Counter)
    for hub, answer in answers:
        for side, way, here, there in (("departures", "out", "departure", "arrival"),
                                       ("arrivals", "in", "arrival", "departure")):
            for r in answer.get(side) or []:
                number = re.fullmatch(r"(\w\w)\s?0*(\d{1,4})", r.get("number") or "")
                code = (r.get("airline") or {}).get("iata") or (number and number.group(1))
                if code not in AIRLINES or not number or r.get("isCargo") \
                        or r.get("codeshareStatus") == "IsCodeshared":
                    continue
                airport = (r.get(there) or {}).get("airport") or {}
                day = ((r.get(here) or {}).get("scheduledTime") or {}).get("local", "")[:10]
                name = (airport.get("name") or "").strip().casefold()
                iata = airport.get("iata") or SPELLINGS.get(name)
                key = (AIRLINES[code], number.group(2), way, hub)
                if iata:
                    by_number[key][iata] += 1
                    by_name[(key[0], name)][iata] += 1
                aircraft = r.get("aircraft") or {}
                rows.append((key, day, iata, name, short_model(aircraft.get("model")), aircraft.get("reg")))
    seen, lost = {}, Counter()
    for key, day, iata, name, model, reg in rows:
        airline, number, way, hub = key
        known = by_number.get(key) or by_name.get((airline, name))
        other = iata or (known.most_common(1)[0][0] if known else None)
        if not other or not day:
            lost[f"{airline}{number} {name or '?'}"] += 1
        elif other != hub:
            f = Flight(hub, way, day, airline, number, other, model, reg)
            k = f[:6]
            if k not in seen or (f.model and not seen[k].model):
                seen[k] = f
    return list(seen.values()), lost


def routes(found: list[Flight]) -> list[dict]:
    """The flights counted up per airline, hub and destination. A flight missing in
    one direction is made up for by the other, so the larger count holds: it also
    places the last stop of a round trip over two cities (Brussels' Africa)."""
    of_reg, groups = defaultdict(Counter), defaultdict(list)
    for f in found:
        groups[(f.airline, f.hub, f.other)].append(f)
        if f.reg and f.model:
            of_reg[f.reg][_jumbo(f.model, f.reg)] += 1
    named = {k: [(_best(of_reg[f.reg]) if of_reg.get(f.reg) else f.model) for f in fs] for k, fs in groups.items()}
    of_airline = defaultdict(Counter)
    for (airline, _, _), models in named.items():
        of_airline[airline].update(m for m in models if m)

    def variant(model, airline, route):
        """A mere family -> its variant on this route, else the airline's only one."""
        if model in FAMILIES:
            here = Counter({m: n for m, n in route.items() if m.startswith(model + "-")})
            fleet = [m for m in of_airline[airline] if m.startswith(model + "-")]
            model = _best(here) or (fleet[0] if len(fleet) == 1 else model)
        return FLEET.get((airline, model), model)

    out = []
    for (airline, hub, dest), fs in sorted(groups.items()):
        ways = {w: Counter(f.number for f in fs if f.way == w) for w in ("out", "in")}
        n = max(sum(c.values()) for c in ways.values())
        if n < 2 and not (ways["out"] and ways["in"]):
            continue  # a single one-way flight: a ferry or a diversion
        route = Counter(m for m in named[(airline, hub, dest)] if m)
        models = Counter()
        for m, c in route.items():
            models[variant(m, airline, route)] += c
        out.append({
            "airline": airline, "hub": hub, "dest": dest, "flights": n,
            # outbound ones, none if only the way back is listed; one seen once
            # beside regular ones is a mix-up
            "flight_numbers": " ".join(k for i, (k, c) in enumerate(ways["out"].most_common()) if c > 1 or not i or n < 3),
            # flights a week per type, the two directions averaged
            "aircraft": {m: max(1, round(c * n / sum(models.values()))) for m, c in models.most_common()},
        })
    return out


# ── asking the provider ─────────────────────────────────────────────────────
def fetch(path: str, key: str, tries: int = 3) -> tuple[dict, Optional[int]]:
    """One call: (answer, units left this month or None if it does not say)."""
    req = urllib.request.Request(f"https://{HOST}{path}", headers={
        "X-RapidAPI-Key": key, "X-RapidAPI-Host": HOST, "User-Agent": "group-timetable/1.0"})
    for attempt in range(tries):
        try:
            with urllib.request.urlopen(req, timeout=40) as resp:
                body = resp.read()
                left = next((v for k, v in resp.headers.items()
                             if "unit" in k.lower() and "remaining" in k.lower()), None)
                return (json.loads(body) if body.strip() else {}), (int(left) if left else None)
        except urllib.error.HTTPError as e:
            text = e.read(300).decode("utf8", "replace").replace(key, "<key>").strip()
            busy = e.code in (429, 500, 502, 503) and "quota" not in text.lower()
            if not busy or attempt == tries - 1:
                raise Refused(f"HTTP {e.code} {text[:200]}") from None
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
            if attempt == tries - 1:
                raise Refused(f"no answer: {e}") from None
        time.sleep(3 * (attempt + 1))
    raise Refused("no answer")


def calls(monday: date) -> list[tuple[str, date, int]]:
    return [(hub, monday + timedelta(days=d), h) for hub in HUBS for d in range(7) for h in range(2)]


def _file(cache: Path, call) -> Path:
    hub, day, half = call
    return cache / f"{hub}_{day.isoformat()}_{HALVES[half][0]}.json"


def drop_old(cache: Path, now: Optional[float] = None) -> None:
    """Delete answers the provider no longer lets us keep."""
    for f in cache.glob("*.json"):
        if (now or time.time()) - f.stat().st_mtime > KEEP_RAW_DAYS * 86400:
            f.unlink()


def _missing(monday: date, cache: Path) -> list:
    return [c for c in calls(monday) if not _file(cache, c).exists()]


def affordable(monday: date, key: str, cache: Path, log=print) -> bool:
    """Whether this month's units cover what `cache` still lacks of the week."""
    cache.mkdir(parents=True, exist_ok=True)
    drop_old(cache)
    todo = _missing(monday, cache)
    if not todo:
        return True
    _, left = fetch("/health/services/airports/EDDF/feeds", key)  # free, and it says what is left
    need = len(todo) * UNITS_PER_CALL
    enough = left is None or left >= need
    log(f"week of {monday}: {len(todo)} calls, {need} units of {left}" + ("" if enough else ": waiting for next month's"))
    return enough


def read_week(monday: date, key: str, cache: Path) -> list:
    """The week's answers, [(hub, answer), ...]; what `cache` has is not asked again."""
    for hub, day, half in _missing(monday, cache):
        _, t0, t1 = HALVES[half]
        time.sleep(PAUSE_S)
        answer, _ = fetch(f"/flights/airports/iata/{hub}/{day}T{t0}/{day}T{t1}"
                          "?direction=Both&withLeg=true&withCodeshared=true&withCargo=false&withPrivate=false", key)
        part = _file(cache, (hub, day, half)).with_suffix(".part")
        part.write_text(json.dumps(answer), encoding="utf8")
        part.rename(_file(cache, (hub, day, half)))
    return [(c[0], json.loads(_file(cache, c).read_text(encoding="utf8"))) for c in calls(monday)]


def load(season: Season, monday: date, basis: str, key: str, cache: Path, log=print) -> list[dict]:
    """A season's rows for group_routes, loaded_at being when the first answer came:
    a plan is as old as that."""
    found, lost = flights(read_week(monday, key, cache))
    first = min(_file(cache, c).stat().st_mtime for c in calls(monday))
    rows = [{"season": season.code, "basis": basis, "week_start": monday, **r,
             "loaded_at": datetime.fromtimestamp(int(first)).astimezone()} for r in routes(found)]
    log(f"{season.code}: {len(found)} flights, {len(rows)} routes"
        + (f"; no airport for {sum(lost.values())}: {', '.join(k for k, _ in lost.most_common(12))}" if lost else ""))
    return rows


# ── the database ────────────────────────────────────────────────────────────
def last_loads(conn) -> Optional[dict]:
    """What the table holds per season; None while there is no table."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('group_routes') IS NOT NULL")
        if not cur.fetchone()[0]:
            return None
        cur.execute("SELECT season, MIN(basis), MIN(loaded_at), COUNT(*) FROM group_routes GROUP BY season")
        return {r[0]: {"basis": r[1], "loaded_at": r[2], "rows": r[3]} for r in cur.fetchall()}


def due(season: Season, today: date, loads: dict, now: datetime) -> Optional[tuple[date, str]]:
    """The week to read for a season now, or None."""
    week = sample_week(season, today)
    have = loads.get(season.code)
    if week is None or (have and now - have["loaded_at"] < timedelta(days=REFRESH_DAYS)
                        and have["basis"] == week[1]):
        return None
    return week


def store(conn, rows: list[dict], before: int) -> None:
    """Replace a season's routes in one go, unless most of them have vanished."""
    if len(rows) < SHRINK_LIMIT * before or not rows:
        raise Refused(f"only {len(rows)} routes after {before}: kept the old ones")
    with conn.cursor() as cur:
        cur.execute("DELETE FROM group_routes WHERE season = %s", (rows[0]["season"],))
        cur.executemany(
            f"INSERT INTO group_routes ({', '.join(COLUMNS)})"
            f" VALUES ({', '.join('%s::jsonb' if c == 'aircraft' else '%s' for c in COLUMNS)})",
            [_values(r) for r in rows])
    conn.commit()


def _values(row: dict) -> list:
    return [json.dumps(row[c]) if c == "aircraft" else row[c] for c in COLUMNS]


def write_csv(rows: list[dict], path: Path) -> None:
    """For COPY ... FROM STDIN CSV HEADER, which takes an empty value for NULL unless
    it is quoted: a route without flight numbers has an empty text."""
    with open(path, "w", newline="", encoding="utf8") as f:
        w = csv.writer(f, quoting=csv.QUOTE_ALL)
        w.writerow(COLUMNS)
        w.writerows(_values(r) for r in rows)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Which group airline flies where, per season")
    ap.add_argument("--dry-run", action="store_true", help="say what is due, ask for nothing")
    ap.add_argument("--season", help="only this one, e.g. S27")
    ap.add_argument("--csv", type=Path, help="write the routes to a file instead of the database")
    ap.add_argument("--cache", type=Path, help="where answers wait (default: LOG_DIR/timetable)")
    args = ap.parse_args(argv)
    today = date.today()
    current = season_at(today)
    seasons = [s for s in (current, season_after(current)) if args.season in (None, s.code)]
    key = os.environ.get("AERODATABOX_KEY", "").strip()

    if args.csv:  # no database: for a first load from a desk
        rows = []
        for season in seasons:
            week = sample_week(season, today)
            print(f"{season.code}: {'out of reach' if week is None else f'week of {week[0]}, {week[1]}'}")
            if week is None or args.dry_run:
                continue
            cache = args.cache or Path("timetable")
            if affordable(week[0], key, cache):
                rows += load(season, *week, key, cache)
        if rows:
            write_csv(rows, args.csv)
        return 0 if rows or args.dry_run else 1

    from lhlogging import config, db
    from lhlogging.utils import setup_logging
    logger = setup_logging("group_timetable")
    if not key:
        logger.info("no AERODATABOX_KEY: nothing to do")
        return 0
    conn = db.get_connection()
    status = 0
    try:
        loads = last_loads(conn)
        if loads is None:
            logger.info("no table group_routes: apply db/init/014_group_routes.sql")
            return 0
        now = datetime.now().astimezone()
        cache = args.cache or Path(config.LOG_DIR) / "timetable"
        for season in seasons:
            week = due(season, today, loads, now)
            if week is None:
                continue
            logger.info(f"{season.code} is due: week of {week[0]}, {week[1]}")
            if args.dry_run:
                continue
            run, stats = None, {"ok": 0, "status": "ok"}
            try:
                if not affordable(week[0], key, cache, logger.info):
                    continue
                run = db.log_batch_start(conn, "group_timetable")
                rows = load(season, *week, key, cache, logger.info)
                store(conn, rows, loads.get(season.code, {}).get("rows", 0))
                stats["ok"] = len(rows)
                for call in calls(week[0]):
                    _file(cache, call).unlink(missing_ok=True)
            except Exception as e:
                conn.rollback()
                logger.error(f"{season.code}: {e}")
                stats.update(status="error", error=1, error_detail=str(e)[:500])
                status = 1
            if run is not None:
                db.log_batch_finish(conn, run, stats)
    finally:
        conn.close()
    return status


if __name__ == "__main__":
    sys.exit(main())
