"""
The network of the Lufthansa Group, for the Network tab of /book: the routes
app/lhlogging/group_timetable.py counted in one ordinary week per season, put
together by city, the seasons side by side.

A city is what a traveller calls it (places.json, from tools/build_places.py):
Haneda and Narita are both Tokyo.

Pure and stdlib-only (like leg_stats.py), so it is unit-tested without a
database.
"""
import json
import unicodedata
from collections import Counter
from datetime import date, timedelta
from functools import lru_cache
from pathlib import Path

# As sold, in the order the page lists them: [name, short name for a narrow column]
AIRLINES = {"LH": ["Lufthansa", "Lufthansa"], "LX": ["SWISS", "SWISS"], "OS": ["Austrian", "Austrian"],
            "SN": ["Brussels Airlines", "Brussels"], "AZ": ["ITA Airways", "ITA"], "4Y": ["Discover", "Discover"],
            "WK": ["Edelweiss", "Edelweiss"], "EW": ["Eurowings", "Eurowings"]}
# The airports the routes are counted from
HUBS = {"FRA": "Frankfurt", "MUC": "Munich", "ZRH": "Zurich", "VIE": "Vienna", "BRU": "Brussels", "FCO": "Rome"}
REGIONS = ("Europe", "Asia-Pacific", "Middle East", "Africa", "North America", "Latin America")
ELSEWHERE = "Elsewhere"  # an airport places.json does not know

COLUMNS = ("season", "basis", "week_start", "airline", "hub", "dest", "flights", "flight_numbers",
           "aircraft", "loaded_at")


@lru_cache(maxsize=1)
def places():
    """{airport: [city, country, region, latitude, longitude] + [its name within the city]}"""
    return json.loads(Path(__file__).with_name("places.json").read_text(encoding="utf8"))


def _last_sunday(year, month):
    d = date(year, month, 31)
    return d - timedelta(days=(d.weekday() + 1) % 7)


def season(code):
    """'W26' -> ('Winter 2026/27', its first day, its last). Summer runs from the
    last Sunday of March, winter from the last Sunday of October."""
    year = 2000 + int(code[1:])
    if code[0] == "S":
        return f"Summer {year}", _last_sunday(year, 3), _last_sunday(year, 10) - timedelta(days=1)
    return f"Winter {year}/{(year + 1) % 100:02d}", _last_sunday(year, 10), _last_sunday(year + 1, 3) - timedelta(days=1)


def _plain(name):
    """As network.js compares names: without accents and capitals."""
    return "".join(c for c in unicodedata.normalize("NFD", name) if not unicodedata.combining(c)).casefold()


def payload(rows, known, today, flying=()):
    """What the page draws. `rows` are group_routes' as dicts of COLUMNS, `known`
    is places(). Seasons that are over are left out. `flying` are the routes with
    published tails, as (airline, from, to): those the timetable lacks (new since
    its week, or none is loaded) are there without counts."""
    seasons = {}
    for r in rows:
        name, first, last = season(r["season"])
        if last >= today:
            s = seasons.setdefault(r["season"], {"code": r["season"], "name": name, "from": first, "basis": r["basis"],
                                                 "week": r["week_start"], "loaded": r["loaded_at"].date()})
            s["loaded"] = min(s["loaded"], r["loaded_at"].date())
    order = sorted(seasons, key=lambda c: seasons[c]["from"])

    cities = {}

    def city(code):
        name, country, region, lat, lon, *within = known.get(code) or [code, "", ELSEWHERE, None, None]
        c = cities.setdefault((name, country), {"name": name, "country": country, "region": region, "at": [lat, lon],
                                                "airports": {}, "routes": {}})
        c["airports"][code] = within[0] if within else ""
        return c

    def route(airline, hub, dest):
        return city(dest)["routes"].setdefault((airline, hub, dest), {
            "airline": airline, "hub": hub, "dest": dest, "seasons": [None] * len(order)})

    for hub in HUBS:        # one can ask for a hub even if no other hub has a flight there
        city(hub)
    # the busiest first: a city is on the map where its first airport lies
    for r in sorted(rows, key=lambda r: -r["flights"]):
        if r["season"] in seasons:
            route(r["airline"], r["hub"], r["dest"])["seasons"][order.index(r["season"])] = {
                "flights": r["flights"], "numbers": r["flight_numbers"].split(),
                # [type, flights a week] in the order of use; JSON objects keep none
                "aircraft": sorted(r["aircraft"].items(), key=lambda kv: (-kv[1], kv[0]))}
    for airline, a, b in flying:
        hub, dest = (a, b) if a in HUBS else (b, a)
        if hub in HUBS:
            route(airline, hub, dest)

    # the page looks a city up by its name, so San José and San Jose need two
    shared = Counter(_plain(c["name"]) for c in cities.values())
    for c in cities.values():
        if shared[_plain(c["name"])] > 1:
            c["name"] += f" ({c['country']})"

    rank = {a: i for i, a in enumerate(AIRLINES)}
    hubs = {h: i for i, h in enumerate(HUBS)}
    for c in cities.values():
        c["airports"] = dict(sorted(c["airports"].items()))
        c["routes"] = [c["routes"][k] for k in sorted(
            c["routes"], key=lambda k: (rank.get(k[0], 99), hubs.get(k[1], 99), k[2]))]
    return {
        "seasons": [{k: v.isoformat() if isinstance(v, date) else v for k, v in seasons[c].items()} for c in order],
        # lists: Flask sends an object's keys in alphabetical order
        "airlines": [[code, *names] for code, names in AIRLINES.items()], "hubs": [[code, name] for code, name in HUBS.items()],
        "cities": sorted(cities.values(), key=lambda c: (c["name"], c["country"])),
    }
