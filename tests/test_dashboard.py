"""dashboard/app.py itself, with stand-ins for Flask and the database: what the
Schedule makes of the plan and of what ADS-B saw, how likely it says a tail is
to fly, and when an aircraft page says its tail last flew.

    python3 -m unittest discover tests
"""
import importlib.util
import os
import re
import sqlite3
import sys
import types
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

DASH = Path(__file__).resolve().parent.parent / "dashboard"
sys.path.insert(0, str(DASH))

UTC = timezone.utc
NOW = datetime(2026, 12, 29, 13, 0, tzinfo=UTC)          # 14:00 in Berlin


class _Flask:
    """Takes every route and hook, and hands the function back as it was."""

    def __init__(self, *a, **kw):
        self.static_folder = str(DASH / "static")

    def after_request(self, fn):
        return fn

    def route(self, *a, **kw):
        return lambda fn: fn

    def add_url_rule(self, *a, **kw):
        pass


def _load():
    """app.py as a module. By path, since the repository has an app/ too; with
    its background threads off."""
    flask = types.ModuleType("flask")
    flask.Flask = _Flask
    flask.jsonify = lambda payload: payload
    flask.request = types.SimpleNamespace(args={})
    flask.Response = flask.abort = flask.redirect = flask.send_from_directory = None
    psycopg = types.ModuleType("psycopg")
    psycopg.rows = types.ModuleType("psycopg.rows")
    dotenv = types.ModuleType("dotenv")
    dotenv.load_dotenv = lambda: None
    spec = importlib.util.spec_from_file_location("dashboard_app", DASH / "app.py")
    module = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, {"flask": flask, "psycopg": psycopg, "psycopg.rows": psycopg.rows,
                                       "dotenv": dotenv}), \
            mock.patch.dict(os.environ, {"POSTGRES_USER": "u", "POSTGRES_PASSWORD": "p",
                                         "DASHBOARD_REFRESHER": "0", "BOOK_MODEL_WARMER": "0"}):
        spec.loader.exec_module(module)
    return module


app = _load()


class _Now(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW.astimezone(tz)


class _Today(date):
    @classmethod
    def today(cls):
        return NOW.date()


def at(text):
    """'12-28 16:10' on the page's Frankfurt clock, which it keeps as fake UTC."""
    return datetime.strptime("2026-" + text, "%Y-%m-%d %H:%M").replace(tzinfo=UTC)


def plan(number, route, dep, arr, minutes, reg="D-ABYF", day=None):
    """A planned flight, times on the clocks of its two airports."""
    a, b = route.split("-")
    dep = at(dep)
    return (date.fromisoformat("2026-" + day) if day else dep.date(), "LH", number, reg, "B748", "3c4b26",
            None, a, b, dep, at(arr), "ONTIME", None, None, "PT%dH%dM" % divmod(minutes, 60), None, NOW)


def seen(callsign, dep, arr, first, last, reg="D-ABYF"):
    """An ADS-B flight as logged, times on the Frankfurt clock (UTC + 1)."""
    return (reg, callsign, dep, arr, at(first) - timedelta(hours=1), at(last) - timedelta(hours=1))


class Schedule(unittest.TestCase):
    def build(self, plans, flights, chances=()):
        """The page's legs as {flight: leg}, and its bars without a plan."""
        def q(conn, sql, params=None):
            if "to_regclass" in sql:
                return [(True,)]
            if "FROM flights f JOIN aircraft a" in sql:
                return sorted(flights, key=lambda f: (f[0], f[4]))
            if "COUNT(DISTINCT registration)" in sql:
                return []
            back = int(re.search(r"o\.flight_date >= CURRENT_DATE - (\d)", sql).group(1))
            return [p for p in plans if p[0] >= NOW.date() - timedelta(days=back)]

        with mock.patch.multiple(app, _q=q, datetime=_Now, date=_Today, _route_endpoints=lambda conn: {},
                                 _allegris_tails=lambda conn: frozenset(), _cabin_configs=lambda conn: {},
                                 _schedule_chances=lambda conn: dict(chances)):
            page = app._build_schedule(None)
        legs = [leg for a in page["airframes"] for leg in a["legs"]]
        return ({leg["fl"]: leg for leg in legs if leg["status"] != "extra"},
                [(leg["fl"], leg["dep"], leg["arr"]) for leg in legs if leg["status"] == "extra"])

    def test_shanghai_is_out_of_reception(self):
        legs, extra = self.build(
            [plan("728", "FRA-PVG", "12-28 15:10", "12-29 10:05", 715),
             plan("729", "PVG-FRA", "12-29 11:55", "12-29 18:50", 835)],
            [seen("DLH728", "EDDF", "UNKN", "12-28 16:03", "12-29 07:07"),
             seen("DLH729", None, None, "12-29 07:07", "12-29 13:58")])
        out, back = legs["LH728"], legs["LH729"]
        self.assertEqual([out["status"], back["status"]], ["tracked", "tracked"])
        self.assertEqual([out["act"][k] for k in ("dep", "arr", "delta")], ["FRA", None, 53])
        # when it left Shanghai, nobody saw: no delay to tell
        self.assertEqual([back["act"][k] for k in ("dep", "arr", "delta")], [None, None, None])
        self.assertEqual(extra, [])

    def test_home_from_shanghai(self):
        legs, extra = self.build(
            [plan("729", "PVG-FRA", "12-28 11:55", "12-28 18:50", 835)],
            [seen("DLH729", None, "EDDF", "12-28 06:55", "12-28 18:39")])
        self.assertEqual((legs["LH729"]["status"], legs["LH729"]["act"]["arr"]), ("tracked", "FRA"))
        self.assertEqual(extra, [])

    def test_a_flight_not_seen_leaving_needs_its_number(self):
        legs, extra = self.build(
            [plan("729", "PVG-FRA", "12-28 11:55", "12-28 18:50", 835)],
            [seen("DLH8439", None, "EDDF", "12-28 07:02", "12-28 18:41")])
        self.assertEqual(legs["LH729"]["status"], "missing")
        self.assertEqual(extra, [])

    def test_seen_at_both_ends(self):
        flown = [seen("DLH456", "EDDF", "KLAX", "12-28 10:40", "12-28 21:50")]
        legs, _ = self.build([plan("456", "FRA-LAX", "12-28 10:15", "12-28 13:10", 715)], flown)
        self.assertEqual((legs["LH456"]["status"], legs["LH456"]["act"]["delta"]), ("tracked", 25))
        legs, _ = self.build([plan("456", "FRA-SFO", "12-28 10:15", "12-28 13:10", 715)], flown)
        self.assertEqual(legs["LH456"]["status"], "deviation")

    def test_in_the_air_the_number_decides(self):
        planned = [plan("430", "FRA-ORD", "12-29 10:50", "12-29 13:05", 555)]
        legs, _ = self.build(planned, [seen("DLH430", "EDDF", None, "12-29 11:14", "12-29 13:58")])
        self.assertEqual(legs["LH430"]["status"], "tracked")
        legs, _ = self.build(planned, [seen("DLH462", "EDDF", None, "12-29 11:14", "12-29 13:58")])
        self.assertEqual(legs["LH430"]["status"], "deviation")

    def test_a_night_flight_home_belongs_to_the_day_it_left(self):
        # flight date the 27th, left San Francisco in the evening, landed on the 28th
        legs, extra = self.build(
            [plan("459", "SFO-MUC", "12-27 21:40", "12-28 17:55", 675, day="12-27")],
            [seen("DLH459", "KSFO", "EDDM", "12-28 07:11", "12-28 17:38")])
        self.assertEqual(legs["LH459"]["status"], "tracked")
        self.assertEqual(extra, [])

    def test_a_leg_over_before_the_window_still_has_its_flight(self):
        # LH572 was due before the 24 hours the page shows. ADS-B followed the
        # aircraft at the gate in Johannesburg until the evening, and has it
        # under the number of the flight before.
        legs, extra = self.build(
            [plan("572", "FRA-JNB", "12-27 22:05", "12-28 09:35", 630),
             plan("573", "JNB-FRA", "12-28 20:00", "12-29 05:40", 640)],
            [seen("DLH573", "EDDF", "FAOR", "12-27 22:41", "12-28 18:55"),
             seen("DLH573", "FAOR", "EDDF", "12-28 18:57", "12-29 05:13")])
        self.assertEqual({fl: leg["status"] for fl, leg in legs.items()}, {"LH573": "tracked"})
        self.assertEqual(extra, [])

    def test_a_leg_not_flown_leaves_its_neighbour_its_flight(self):
        legs, extra = self.build(
            [plan("431", "ORD-FRA", "12-28 15:20", "12-29 06:35", 495),
             plan("457", "LAX-FRA", "12-28 14:50", "12-29 10:35", 645)],
            [seen("DLH457", "KLAX", "EDDF", "12-28 23:59", "12-29 10:20")])
        self.assertEqual([legs["LH431"]["status"], legs["LH457"]["status"]], ["missing", "tracked"])
        self.assertEqual(extra, [])

    def test_a_callsign_without_the_number_is_matched_by_time(self):
        legs, extra = self.build(
            [plan("430", "FRA-ORD", "12-28 10:50", "12-28 13:05", 555)],
            [seen("DLH4YA", "EDDF", "KORD", "12-28 11:14", "12-28 20:02")])
        self.assertEqual(legs["LH430"]["status"], "tracked")
        self.assertEqual(extra, [])

    def test_a_flight_nobody_planned(self):
        _, extra = self.build(
            [plan("430", "FRA-ORD", "12-29 22:50", "12-30 01:05", 555)],
            [seen("DLH9913", "KLAX", "KSBD", "12-28 16:00", "12-28 16:26"),
             seen("DLH9866", "EDDF", "UNKN", "12-28 20:00", "12-29 06:58")])
        self.assertEqual(extra, [("DLH9913", "LAX", "KSBD"), ("DLH9866", "FRA", "?")])

    def test_a_planned_flight_carries_the_chance_of_its_own_tail(self):
        day = date(2026, 12, 30)
        legs, _ = self.build(
            [plan("430", "FRA-ORD", "12-30 10:50", "12-30 13:05", 555),
             plan("431", "ORD-FRA", "12-30 15:20", "12-31 06:35", 495),
             plan("456", "FRA-LAX", "12-31 10:15", "12-31 13:10", 715)], [],
            {(day, "LH", "430"): ("D-ABYF", 87), (day, "LH", "431"): ("D-ABYK", 91)})
        # LH431's is the chance of the tail it had before, LH456 has none yet
        self.assertEqual([legs[fl]["chance"] for fl in ("LH430", "LH431", "LH456")], [87, None, None])


class Chance(unittest.TestCase):
    """How likely the published tail is to fly: one number for the Schedule's
    bar and for the flight's dialog, from a model that knows the plan shown."""

    DAY = date(2026, 12, 31)

    @staticmethod
    def row(day, number, tail, truth=None, seen=NOW - timedelta(hours=1)):
        """A row of fis_legs: FRA-ORD, its tail published 100 hours before."""
        dep = datetime(day.year, day.month, day.day, 9, 50, tzinfo=UTC)
        return (day, "LH", number, "FRA", "ORD", dep, dep, dep, "B748", truth, False, tail, "ONTIME",
                seen, 100.0, [[100.0, tail]], 555, None, None, None)

    def setUp(self):
        # 55 days of five tails taking turns, D-ABYT in for every sixth: 46 kept their flight
        tails = ("D-ABYA", "D-ABYC", "D-ABYF", "D-ABYH", "D-ABYI")
        rows = [self.row(NOW.date() - timedelta(days=n), "430", tails[n % 5], "D-ABYT" if n % 6 == 0 else tails[n % 5])
                for n in range(1, 56)]
        self.ahead = self.row(self.DAY, "430", "D-ABYF")
        self.stats = app.booking_model.build_stats([app._leg_from_row(r) for r in rows], NOW)

    def patched(self, **kw):
        leg = app._leg_from_row(self.ahead)
        return mock.patch.multiple(app, **dict(dict(
            datetime=_Now, date=_Today, _upcoming_legs=lambda conn, **k: [leg],
            _booking_model=lambda conn, legs=(): (self.stats, [])), **kw))

    def dialog(self):
        def q(conn, sql, params=None):
            if sql.startswith("LEGS"):
                return [self.ahead]
            if "LIMIT 1" in sql:
                return [("D-ABYF", "B748", "FRA", "ORD", at("12-31 10:50"), at("12-31 13:05"), "ONTIME",
                         None, None, None, {}, NOW.date())]
            return []
        with self.patched(_q=q, _db=lambda: types.SimpleNamespace(close=lambda: None), _leg_sql=lambda conn: "LEGS",
                          _allegris_tails=lambda conn: frozenset(), _tail_subtypes=lambda conn: {}):
            return app.api_schedule_flight("LH", "430", self.DAY.isoformat())

    def test_the_bar_and_the_dialog_say_the_same(self):
        with self.patched():
            chances = app._schedule_chances(None)
        self.assertAlmostEqual(self.dialog()["hold"]["p"], 46 / 55)
        # to the nearest percent, as the dialog writes it: a step starts at 85
        self.assertEqual(chances, {(self.DAY, "LH", "430"): ("D-ABYF", 84)})

    def test_a_tail_not_read_lately_has_no_chance(self):
        self.ahead = self.row(self.DAY, "430", "D-ABYF", seen=NOW - timedelta(hours=40))
        with self.patched():
            self.assertEqual(app._schedule_chances(None), {})

    def test_the_schedule_stands_without_the_model(self):
        def gone(conn, **kw):
            raise RuntimeError("no fis_legs")
        with self.patched(_booking_model=lambda conn, legs=(): (None, None)):
            self.assertEqual(app._schedule_chances(None), {})
        with self.patched(_upcoming_legs=gone):
            self.assertEqual(app._schedule_chances(None), {})

    def test_a_swap_since_the_last_fit_asks_for_a_new_one(self):
        before, after = (app._leg_from_row(self.row(self.DAY, "430", t)) for t in ("D-ABYF", "D-ABYK"))
        fits = []

        def fit(conn):
            fits.append(conn)
            app._model_cache.update(ts=NOW.timestamp(), stats="new", ahead=[after])
            return True

        with mock.patch.dict(app._model_cache, ts=NOW.timestamp(), stats="old", legs=[], ahead=[before]), \
                mock.patch.multiple(app, datetime=_Now, _build_model=fit):
            said = [app._booking_model(None, *legs)[0] for legs in ((), ([before],), ([after],), ([after],))]
        self.assertEqual(said, ["old", "old", "new", "new"])
        self.assertEqual(len(fits), 1)


class LastFlown(unittest.TestCase):
    """The leg layer knows the fleets that are read; ADS-B knows every tail."""

    def status(self, legs=None, flights=(), position=None, reg="D-AIXL"):
        db = sqlite3.connect(":memory:")
        db.create_function("btrim", 1, lambda s: s and s.strip())
        db.execute("CREATE TABLE flights (icao24, callsign, departure_airport_icao, arrival_airport_icao,"
                   " first_seen, last_seen, duration_minutes)")
        db.executemany("INSERT INTO flights VALUES ('3c670c',?,?,?,?,?,?)", flights)

        def q(conn, sql, params=None):
            if "FROM flights" in sql:
                got = db.execute(sql.replace("%s", "?"), params).fetchall()
                return [(datetime.fromisoformat(r[0]),) for r in got]
            if "FROM aircraft WHERE" in sql:
                return [("3c670c", "A359", "A350-941", True, None, None)]
            return []

        stats = types.SimpleNamespace(last_flown={reg: legs} if legs else {}, tail_type={})
        with mock.patch.multiple(app, _q=q, datetime=_Now, _db=lambda: types.SimpleNamespace(close=db.close),
                                 _booking_model=lambda conn: (stats, []), _aircraft_has_serial=lambda conn: True,
                                 _upcoming_legs=lambda conn, **kw: [], _adsb_last_seen=lambda conn, icao24: position,
                                 _cabin_configs=lambda conn: {}, _tail_subtypes=lambda conn: {},
                                 _allegris_tails=lambda conn: frozenset(), _airframe_photo=lambda reg, ftype: None):
            return app.api_airframe(reg)["status"]

    @staticmethod
    def flight(callsign, dep, arr, days_ago, minutes):
        end = NOW - timedelta(days=days_ago)
        return (callsign, dep, arr, (end - timedelta(minutes=minutes)).isoformat(), end.isoformat(), minutes)

    def test_a_fleet_that_is_not_read(self):
        flown = [self.flight("DLH521", "MMMX", "EDDM", 0.2, 640)]
        self.assertEqual(self.status(NOW - timedelta(days=16), flown)["idle_days"], 0.2)
        self.assertEqual(self.status(None, flown)["idle_days"], 0.2)

    def test_the_newer_of_the_two(self):
        self.assertEqual(self.status(NOW - timedelta(days=1), [self.flight("DLH520", "EDDM", "MMMX", 2, 700)])
                         ["idle_days"], 1.0)

    def test_in_the_air_now(self):
        up = {"at": (NOW - timedelta(minutes=2)).isoformat(), "on_ground": False}
        self.assertEqual(self.status(NOW - timedelta(days=16), position=up)["idle_days"], 0.0)
        down = dict(up, on_ground=True)
        self.assertEqual(self.status(NOW - timedelta(days=16), position=down)["idle_days"], 16.0)

    def test_what_a_parked_aircraft_leaves_in_the_log_is_no_flight(self):
        ferry = self.flight("DLH9913", "KLAX", "KSBD", 11.6, 26)
        ghosts = [self.flight("  ", None, "UNKN", 1, 334), self.flight("AZE599", None, "UNKN", 2, 200),
                  self.flight("DLH9913", "KSBD", "KSBD", 3, 4)]
        self.assertEqual(self.status(None, ghosts + [ferry])["idle_days"], 11.6)
        self.assertIsNone(self.status(None, ghosts)["idle_days"])


if __name__ == "__main__":
    unittest.main()
