"""dashboard/group_network.py: what /book's Network tab draws from the routes of
app/lhlogging/group_timetable.py and from the flights with published tails, and
the endpoints that serve it. The routes here are made up.

    python3 -m unittest discover tests
"""
import ast
import json
import re
import shlex
import sys
import types
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
DASH = ROOT / "dashboard"
sys.path.insert(0, str(DASH))
sys.path.insert(0, str(ROOT / "app"))
import group_network as gn  # noqa: E402
from lhlogging import group_timetable  # noqa: E402

TODAY = date(2027, 1, 1)


def route(season, airline, hub, dest, flights=7, numbers="1", aircraft=None, loaded=1):
    return {"season": season, "basis": "flown" if season == "W26" else "planned",
            "week_start": date(2026, 12, 7) if season == "W26" else date(2027, 6, 7), "airline": airline, "hub": hub,
            "dest": dest, "flights": flights, "flight_numbers": numbers, "aircraft": aircraft or {"A350-900": flights},
            "loaded_at": datetime(2027, 1, loaded, 4, 40, tzinfo=timezone.utc)}


def drawn(rows, today=TODAY, flying=()):
    return json.loads(json.dumps(gn.payload(rows, gn.places(), today, flying), sort_keys=True))      # as Flask sends it


def cities(p):
    """Those with routes: the hubs are always in the list."""
    return [c for c in p["cities"] if c["routes"]]


class PayloadTest(unittest.TestCase):
    def test_a_city_is_all_its_airports(self):
        city, = cities(drawn([route("W26", "LH", "FRA", "HND"), route("W26", "LX", "ZRH", "NRT")]))
        self.assertEqual((city["name"], city["country"], city["region"]), ("Tokyo", "JP", "Asia-Pacific"))
        self.assertEqual(city["airports"], {"HND": "Haneda", "NRT": "Narita"})
        self.assertEqual([(r["airline"], r["dest"]) for r in city["routes"]], [("LH", "HND"), ("LX", "NRT")])

    def test_the_seasons_stand_side_by_side(self):
        p = drawn([route("S27", "LH", "FRA", "ICN", 7, "712", {"A350-900": 7}, loaded=2), route("S27", "LX", "ZRH", "ICN", 3, "122"),
                   route("W26", "LH", "FRA", "ICN", 5, "712 718", {"787-9": 1, "A350-900": 4})])
        self.assertEqual([(s["code"], s["name"], s["basis"], s["week"], s["loaded"]) for s in p["seasons"]],
                         [("W26", "Winter 2026/27", "flown", "2026-12-07", "2027-01-01"),
                          ("S27", "Summer 2027", "planned", "2027-06-07", "2027-01-01")])
        lh, lx = cities(p)[0]["routes"]
        self.assertEqual(lh["seasons"][0], {"flights": 5, "numbers": ["712", "718"], "aircraft": [["A350-900", 4], ["787-9", 1]]})
        self.assertEqual([lx["seasons"][0], lx["seasons"][1]["flights"]], [None, 3])

    def test_a_season_that_is_over_is_gone(self):
        rows = [route("W26", "LH", "FRA", "HND"), route("S27", "LH", "FRA", "NRT")]
        self.assertEqual(len(drawn(rows, date(2027, 3, 27))["seasons"]), 2)
        p = drawn(rows, date(2027, 3, 28))
        self.assertEqual([s["code"] for s in p["seasons"]], ["S27"])
        self.assertEqual([r["dest"] for r in cities(p)[0]["routes"]], ["NRT"])

    def test_airlines_and_hubs_keep_their_order(self):
        rows = [route("W26", a, h, "HND") for a, h in (("AZ", "FCO"), ("LX", "ZRH"), ("LH", "MUC"), ("LH", "FRA"))]
        p = drawn(rows)
        self.assertEqual([(r["airline"], r["hub"]) for r in cities(p)[0]["routes"]],
                         [("LH", "FRA"), ("LH", "MUC"), ("LX", "ZRH"), ("AZ", "FCO")])
        self.assertEqual([a[0] for a in p["airlines"]], list(gn.AIRLINES))
        self.assertEqual(p["hubs"][0], ["FRA", "Frankfurt"])

    def test_an_airport_without_a_place_still_shows(self):
        city, = cities(drawn([route("W26", "LH", "FRA", "QQQ")]))
        self.assertEqual((city["name"], city["region"], city["at"]), ("QQQ", "Elsewhere", [None, None]))

    def test_two_cities_of_one_name_are_told_apart(self):
        p = drawn([route("W26", "LH", "FRA", "SJO"), route("W26", "LH", "FRA", "SJC"), route("W26", "LH", "FRA", "HND")])
        self.assertEqual([c["name"] for c in cities(p)], ["San Jose (US)", "San José (CR)", "Tokyo"])

    def test_no_routes_no_seasons(self):
        self.assertEqual((drawn([])["seasons"], cities(drawn([]))), ([], []))

    def test_a_city_is_where_its_busiest_airport_is(self):
        for busy, quiet in (("HND", "NRT"), ("NRT", "HND")):
            city, = cities(drawn([route("W26", "LX", "ZRH", quiet, 3), route("W26", "LH", "FRA", busy, 14)]))
            self.assertEqual(city["at"], gn.places()[busy][3:5])

    def test_every_hub_can_be_asked_for(self):
        self.assertEqual({c["name"] for c in drawn([])["cities"]}, set(gn.HUBS.values()))
        frankfurt, = cities(drawn([route("W26", "LH", "MUC", "FRA")]))
        self.assertEqual((frankfurt["name"], frankfurt["routes"][0]["hub"]), ("Frankfurt", "MUC"))

    def test_a_route_with_tails_the_timetable_lacks(self):
        tokyo, = cities(drawn([route("W26", "LX", "ZRH", "NRT", 5)], flying=[("LH", "HND", "FRA"), ("LH", "FRA", "HND"), ("LX", "ZRH", "NRT"), ("LH", "LOS", "SSG")]))
        self.assertEqual([(r["airline"], r["hub"], r["dest"], r["seasons"] and [s and s["flights"] for s in r["seasons"]]) for r in tokyo["routes"]],
                         [("LH", "FRA", "HND", [None]), ("LX", "ZRH", "NRT", [5])])

    def test_without_a_timetable_the_routes_with_tails_are_left(self):
        p = drawn([], flying=[("LH", "FRA", "HND")])
        self.assertEqual((p["seasons"], [(c["name"], c["routes"][0]["seasons"]) for c in cities(p)]), ([], [("Tokyo", [])]))


class AgreementTest(unittest.TestCase):
    """The loader and the dashboard run in two containers and share no code."""

    def test_both_read_a_season_the_same(self):
        for day in (date(2026, 10, 24), date(2027, 1, 1), date(2027, 4, 1), date(2029, 12, 31)):
            s = group_timetable.season_at(day)
            self.assertEqual(gn.season(s.code)[1:], (s.start, s.end), s.code)
        self.assertEqual(gn.season("W99")[0], "Winter 2099/00")

    def test_both_know_the_same_airlines_and_hubs(self):
        self.assertEqual(set(gn.AIRLINES), set(group_timetable.AIRLINES.values()))
        self.assertEqual(tuple(gn.HUBS), group_timetable.HUBS)

    def test_the_table_has_every_column(self):
        sql = (ROOT / "db" / "init" / "014_group_routes.sql").read_text()
        for column in (*group_timetable.COLUMNS, *gn.COLUMNS):
            self.assertRegex(sql, r"(?m)^    %s " % column)


class PlacesTest(unittest.TestCase):
    """dashboard/places.json, which tools/build_places.py writes."""

    def test_what_a_traveller_calls_it(self):
        places = gn.places()
        for code, city in {"NRT": "Tokyo", "HND": "Tokyo", "ICN": "Seoul", "MXP": "Milan", "EWR": "New York", "IAD": "Washington",
                           "KUL": "Kuala Lumpur", "FNC": "Madeira", "GVA": "Geneva", "ATH": "Athens", "LJU": "Ljubljana", "TIA": "Tirana",
                           "SKP": "Skopje", "GRZ": "Graz", "AOI": "Ancona"}.items():
            self.assertEqual(places[code][0], city, code)
        self.assertEqual([places[h][0] for h in gn.HUBS], list(gn.HUBS.values()))

    def test_every_airport_has_a_position(self):
        for code, (city, country, region, lat, lon, *_) in gn.places().items():
            self.assertTrue(-90 <= lat <= 90 and -180 <= lon <= 180, code)
        self.assertEqual([round(x) for x in gn.places()["HND"][3:5]], [36, 140])

    def test_every_region_has_a_place_on_the_page(self):
        self.assertEqual({p[2] for p in gn.places().values()}, set(gn.REGIONS))
        script = (DASH / "static" / "js" / "network.js").read_text()
        for region in (*gn.REGIONS, gn.ELSEWHERE):
            self.assertIn("'%s'" % region, script)

    def test_the_image_carries_the_list(self):
        copied = {f for line in (DASH / "Dockerfile").read_text().splitlines() if line.startswith("COPY ") for f in shlex.split(line)[1:-1]}
        self.assertLessEqual({"group_network.py", "places.json"}, copied)


class EndpointTest(unittest.TestCase):
    def ask(self, tables, rows=(), legs=()):
        from test_dashboard import app
        conn = mock.Mock()
        with mock.patch.multiple(app, _db=lambda: conn, _q1=lambda c, sql, params=None: any(f"'{t}'" in sql for t in tables),
                                 _q=lambda c, sql, params=None: [tuple(r[k] for k in gn.COLUMNS) for r in rows],
                                 _upcoming_legs=lambda c: list(legs)), \
                mock.patch.object(app, "date", mock.Mock(today=lambda: TODAY)):
            answer = app.api_book_group()
        conn.close.assert_called_once()
        return answer

    def test_the_routes_by_city(self):
        city, = cities(self.ask(["group_routes"], [route("W26", "LH", "FRA", "HND")]))
        self.assertEqual(city["name"], "Tokyo")

    def test_before_the_migration_it_has_no_season(self):
        self.assertEqual(self.ask([])["seasons"], [])

    def test_before_the_migration_the_routes_with_tails_are_there(self):
        legs = [{"airline": "LH", "dep": "FRA", "arr": "HND", "segments": None},
                {"airline": "LH", "dep": "FRA", "arr": "SSG", "segments": [{"dep": "FRA", "arr": "LOS"}, {"dep": "LOS", "arr": "SSG"}]}]
        p = self.ask(["fis_legs"], legs=legs)
        self.assertEqual((p["seasons"], [(c["name"], [(r["hub"], r["dest"]) for r in c["routes"]]) for c in cities(p)]),
                         ([], [("Lagos", [("FRA", "LOS")]), ("Tokyo", [("FRA", "HND")])]))

    def test_where_a_tail_has_been_is_on_the_map(self):
        from test_dashboard import app
        flown = datetime.now(timezone.utc) - timedelta(days=3)
        legs = [{"dep_utc": flown, "fleet_type": "B748", "dep": dep, "arr": arr, "segments": None, "truth_tail": "D-ABYT", "seat_config": None}
                for dep, arr in (("FRA", "GRU"), ("GRU", "FRA"), ("FRA", "QQQ"))]
        stats = types.SimpleNamespace(tail_type={"D-ABYT": "B748"})
        with mock.patch.multiple(app, _db=mock.Mock, _booking_model=lambda c: (stats, legs), _allegris_tails=lambda c: set(), _cabin_configs=lambda c: {}), \
                mock.patch.object(app.leg_stats, "flown", lambda ls: list(ls)):
            p = app.api_book_network()
        self.assertEqual(p["airports"]["GRU"], {"name": "São Paulo", "lat": gn.places()["GRU"][3], "lon": gn.places()["GRU"][4]})
        self.assertEqual(([(r["a"], r["b"], r["tails"]) for r in p["routes"]][0], p["unplaced"]), (("FRA", "GRU", {"D-ABYT": 2}), ["QQQ"]))


class PageTest(unittest.TestCase):
    """The parts of /book that its scripts reach for by name are on the page."""

    def test_every_part_is_there(self):
        spec = next(ast.literal_eval(n.value) for n in ast.parse((DASH / "app.py").read_text(encoding="utf8")).body
                    if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "_BOOK")
        ids = set(re.findall(r'\bid="([^"]+)"', spec["main"]))
        scripts = [(DASH / "static" / "js" / s).read_text(encoding="utf8") for s in ("book.js", "network.js", "routemap.js")]
        asked = {i for s in scripts for i in re.findall(r"\$\('([\w-]+)'\)", s)} | set(re.findall(r"makeTok\('([\w-]+)'", scripts[0]))
        self.assertLessEqual(asked, ids)
        modes = re.search(r"\[('plan'[^\]]*)\]\.forEach", scripts[0]).group(1).replace("'", "").split(",")
        self.assertEqual([f"m-{m}" for m in modes], re.findall(r'id="(m-\w+)"', spec["main"]))
        self.assertEqual(modes, re.findall(r'data-mode="(\w+)"', spec["main"]))
        self.assertLess(spec["scripts"].index("routemap.js"), spec["scripts"].index("network.js"))       # each uses the one before
        self.assertLess(spec["scripts"].index("network.js"), spec["scripts"].index("book.js"))


class CreditTest(unittest.TestCase):
    """The provider asks for its name and a link that says where a visitor came from."""

    def test_the_view_names_and_links_the_source(self):
        script = (DASH / "static" / "js" / "network.js").read_text()
        link = script.split('href="https://aerodatabox.com"')[1].split("</a>")[0]
        self.assertIn(">AeroDataBox", link)
        self.assertNotIn("noreferrer", link)


if __name__ == "__main__":
    unittest.main()
