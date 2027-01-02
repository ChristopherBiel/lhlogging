"""app/lhlogging/group_timetable.py: which week stands for a season, what it
makes of the provider's answers, and how the job loads them. Every answer here
is made up; the real ones may not be kept, let alone published.

    python3 -m unittest discover tests
"""
import json
import os
import sys
import tempfile
import time
import types
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app"))
from lhlogging import group_timetable as gt  # noqa: E402

MONDAY = date(2026, 12, 7)


def row(number, other, day=0, model="Airbus A350-900", reg=None, side="departures", airline=None, name=None, **more):
    """One line of an airport's timetable; `other` is the airport at the other end."""
    here, there = ("departure", "arrival") if side == "departures" else ("arrival", "departure")
    airport = {"name": name or "Town of " + str(other)}
    if other:
        airport["iata"] = other
    return {"number": number, "airline": {"iata": airline or number[:2]}, "codeshareStatus": "IsOperator",
            "isCargo": False, "aircraft": {"model": model, "reg": reg},
            here: {"scheduledTime": {"local": f"{MONDAY + timedelta(days=day)} 10:00+01:00"}},
            there: {"airport": airport}, **more}


def week(*rows, hub="FRA", side="departures"):
    return [(hub, {side: list(rows)})]


def daily(number, other, days=range(7), **kw):
    return [row(number, other, d, **kw) for d in days]


def count(*answers):
    return {(r["airline"], r["hub"], r["dest"]): r for r in gt.routes(gt.flights([a for w in answers for a in w])[0])}


class SeasonTest(unittest.TestCase):
    def test_seasons_change_on_the_last_sundays(self):
        self.assertEqual(gt.season_at(date(2027, 3, 27)).code, "W26")
        self.assertEqual(gt.season_at(date(2027, 3, 28)), ("S27", date(2027, 3, 28), date(2027, 10, 30)))
        self.assertEqual(gt.season_at(date(2027, 10, 31)).code, "W27")
        self.assertEqual(gt.season_at(date(2027, 1, 1)), ("W26", date(2026, 10, 25), date(2027, 3, 27)))
        self.assertEqual(gt.season_after(gt.season_at(date(2027, 1, 1))).code, "S27")

    def test_the_season_we_are_in_is_its_last_full_week_as_flown(self):
        w26 = gt.season_at(date(2027, 1, 1))
        self.assertEqual(gt.sample_week(w26, date(2026, 12, 18)), (date(2026, 12, 7), "flown"))
        self.assertEqual(gt.sample_week(w26, date(2027, 1, 20)), (date(2027, 1, 11), "flown"))

    def test_no_week_around_christmas(self):
        self.assertEqual(gt.sample_week(gt.season_at(date(2027, 1, 1)), date(2027, 1, 12)), (date(2026, 12, 7), "flown"))

    def test_a_new_season_is_its_plan_until_it_has_settled(self):
        s27 = gt.season_at(date(2027, 4, 1))
        self.assertEqual(gt.sample_week(s27, date(2027, 4, 20))[1], "planned")
        self.assertEqual(gt.sample_week(s27, date(2027, 6, 1)), (date(2027, 5, 24), "flown"))

    def test_the_season_to_come_is_a_planned_week_near_its_middle(self):
        s27 = gt.season_after(gt.season_at(date(2027, 1, 1)))
        self.assertEqual(gt.sample_week(s27, date(2027, 1, 1)), (date(2027, 6, 7), "planned"))
        self.assertEqual(gt.sample_week(s27, date(2026, 11, 1)), (date(2027, 4, 19), "planned"))   # as far as the plan goes
        self.assertIsNone(gt.sample_week(s27, date(2026, 9, 1)))


class FlightsTest(unittest.TestCase):
    def found(self, *rows, **kw):
        return gt.flights(week(*rows, **kw))

    def test_the_groups_own_passenger_flights_and_no_others(self):
        found, lost = self.found(
            row("LH 716", "HND"), row("UA 31", "EWR"), row("LH 7001", "EWR", codeshareStatus="IsCodeshared"),
            row("LH 8400", "ORD", isCargo=True), row("LH 7V", "HND"))      # the last is a radio callsign
        self.assertEqual([(f.airline, f.number, f.other) for f in found], [("LH", "716", "HND")])
        self.assertFalse(lost)

    def test_city_airlines_and_air_dolomiti_are_sold_as_lufthansa(self):
        found, _ = self.found(row("VL 1944", "BER"), row("EN 311", "FLR"), row("LH 1944", "BER"))
        self.assertEqual([(f.airline, f.number) for f in found], [("LH", "1944"), ("LH", "311")])   # one flight, not two

    def test_an_airline_without_a_code_is_told_by_the_flight_number(self):
        r = row("4Y 80", "YHZ")
        r["airline"] = {"name": "Flight Alaska"}
        self.assertEqual(self.found(r)[0][0].airline, "4Y")

    def test_a_row_that_names_only_a_city(self):
        found, lost = self.found(
            *daily("LH 902", "LHR", range(3), name="London"), row("LH 936", "LCY", name="London"),
            row("LH 902", None, 3, name="Londres"),                         # as on its other days
            row("LH 924", None, name="London"),                            # where the airline mostly goes
            row("LH 760", None, name="Deli"),                              # the source's own spelling
            row("LH 1", None, name="Nowhere"))
        self.assertEqual([f.other for f in found], ["LHR"] * 3 + ["LCY", "LHR", "LHR", "DEL"])
        self.assertEqual(dict(lost), {"LH1 nowhere": 1})


class RoutesTest(unittest.TestCase):
    def test_flights_a_week_by_airline_hub_and_destination(self):
        r = count(week(*daily("LH 716", "HND")), week(*daily("LH 714", "HND", range(5)), hub="MUC"))
        self.assertEqual({k: v["flights"] for k, v in r.items()}, {("LH", "FRA", "HND"): 7, ("LH", "MUC", "HND"): 5})
        self.assertEqual(r[("LH", "FRA", "HND")]["flight_numbers"], "716")

    def test_the_fuller_direction_counts(self):
        r = count(week(*daily("LH 710", "NRT", range(2))), week(*daily("LH 711", "NRT", side="arrivals"), side="arrivals"))
        self.assertEqual(r[("LH", "FRA", "NRT")]["flights"], 7)
        self.assertEqual(r[("LH", "FRA", "NRT")]["flight_numbers"], "710")      # outbound, whichever is fuller

    def test_only_the_way_back_has_no_outbound_number(self):
        r = count(week(*daily("SN 466", "EBB", side="arrivals"), hub="BRU", side="arrivals"))
        self.assertEqual((r[("SN", "BRU", "EBB")]["flights"], r[("SN", "BRU", "EBB")]["flight_numbers"]), (7, ""))

    def test_a_ferry_is_no_route_but_a_weekly_return_is(self):
        self.assertEqual(count(week(row("LH 9917", "LBG"))), {})
        self.assertEqual(count(week(row("WK 232", "AUH")), week(row("WK 233", "AUH", side="arrivals"), side="arrivals"))
                         [("WK", "FRA", "AUH")]["flights"], 1)

    def test_a_number_seen_once_beside_regular_ones_is_dropped(self):
        r = count(week(*daily("LH 430", "ORD", range(6)), row("LH 999", "ORD", 6)))
        self.assertEqual(r[("LH", "FRA", "ORD")]["flight_numbers"], "430")

    def test_aircraft_add_up_to_the_flights(self):
        r = count(week(*daily("LH 714", "HND", range(4)), *daily("LH 714", "HND", range(4, 7), model="Airbus A350-1000")))
        self.assertEqual(r[("LH", "FRA", "HND")]["aircraft"], {"A350-900": 4, "A350-1000": 3})

    def test_a_mere_family_is_told_by_the_same_aircraft_then_by_the_route(self):
        r = count(week(row("LH 714", "HND", 0, "Airbus A350", "D-AIFA"), row("LH 768", "SIN", 1, "Airbus A350-1000", "D-AIFA"),
                       *daily("LH 714", "HND", (1, 2), model="Airbus A350-900", reg="D-AIXA"), row("LH 714", "HND", 3, "Airbus A350", "D-AIXB")))
        self.assertEqual(r[("LH", "FRA", "HND")]["aircraft"], {"A350-900": 3, "A350-1000": 1})

    def test_then_by_what_the_airline_flies(self):
        r = count(week(*daily("LX 160", "NRT", model="Boeing 777"), hub="ZRH"),
                  week(*daily("LX 176", "SIN", model="Airbus A330-300"), *daily("LX 52", "BOS", model="Airbus A330"), hub="ZRH"))
        self.assertEqual(r[("LX", "ZRH", "NRT")]["aircraft"], {"777-300ER": 7})
        self.assertEqual(r[("LX", "ZRH", "BOS")]["aircraft"], {"A330-300": 7})

    def test_lufthansas_two_jumbos_are_told_by_registration(self):
        """The source calls both by variants of the 1970s."""
        r = count(week(*daily("LH 716", "HND", model="Boeing 747-200", reg="D-ABYN"), *daily("LH 780", "SIN", model="Boeing 747", reg="D-ABVM")))
        self.assertEqual(r[("LH", "FRA", "HND")]["aircraft"], {"747-8": 7})
        self.assertEqual(r[("LH", "FRA", "SIN")]["aircraft"], {"747-400": 7})

    def test_names_as_people_write_them(self):
        for source, name in {"Airbus A320 NEO": "A320neo", "Airbus A320 (Sharklets)": "A320", "Airbus A380-800": "A380",
                             "Embraer 195": "E195", "Erj-190-100": "E190", "Boeing 787-9": "787-9", "BCS3": "A220-300",
                             "": None, None: None}.items():
            self.assertEqual(gt.short_model(source), name, source)


class CacheTest(unittest.TestCase):
    """Answers are paid for with units, and may be kept for seven days."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cache = Path(tmp.name)
        patch = mock.patch.object(gt.time, "sleep")
        patch.start()
        self.addCleanup(patch.stop)
        self.asked = []

    def provider(self, left):
        def fetch(path, key, tries=3):
            self.asked.append(path)
            return {"departures": []}, left
        return mock.patch.object(gt, "fetch", fetch)

    def test_a_week_is_six_hubs_two_halves_a_day(self):
        with self.provider(400):
            self.assertEqual(len(gt.read_week(MONDAY, "k", self.cache)), 84)
        self.assertIn("/flights/airports/iata/FCO/2026-12-13T12:00/2026-12-13T23:59?", self.asked[-1])

    def test_what_is_there_is_not_asked_again(self):
        with self.provider(400):
            gt.read_week(MONDAY, "k", self.cache)
            self.asked.clear()
            gt._file(self.cache, ("FRA", MONDAY, 1)).unlink()
            gt.read_week(MONDAY, "k", self.cache)
        self.assertEqual(len(self.asked), 1)

    def test_it_starts_only_if_the_units_last(self):
        said = []
        with self.provider(167):
            self.assertFalse(gt.affordable(MONDAY, "k", self.cache, said.append))
        with self.provider(168):
            self.assertTrue(gt.affordable(MONDAY, "k", self.cache, said.append))
        self.assertEqual(len(self.asked), 2)                       # one free question each, no timetable
        self.assertTrue(all("/health/" in p for p in self.asked))

    def test_routes_are_as_old_as_their_first_answer(self):
        with self.provider(400):
            gt.read_week(MONDAY, "k", self.cache)
            first = gt._file(self.cache, ("FRA", MONDAY, 0))
            first.write_text(json.dumps({"departures": daily("LH 716", "HND")}))
            os.utime(first, (1_700_000_000,) * 2)
            rows = gt.load(gt.season_at(MONDAY), MONDAY, "flown", "k", self.cache, log=lambda text: None)
        self.assertEqual([(r["dest"], r["loaded_at"].timestamp()) for r in rows], [("HND", 1_700_000_000)])

    def test_a_file_has_no_value_that_postgres_reads_as_null(self):
        found = gt.routes(gt.flights(week(*daily("SN 466", "EBB", side="arrivals"), hub="BRU", side="arrivals"))[0])
        path = self.cache / "routes.csv"
        gt.write_csv([{"season": "W26", "basis": "flown", "week_start": MONDAY, "loaded_at": datetime(2027, 1, 1), **r} for r in found], path)
        head, line = path.read_text(encoding="utf8").splitlines()
        self.assertEqual(head.replace('"', "").split(","), list(gt.COLUMNS))
        self.assertIn(',"7","","{', line)

    def test_old_answers_are_deleted(self):
        old, new = gt._file(self.cache, ("FRA", MONDAY, 0)), gt._file(self.cache, ("FRA", MONDAY, 1))
        for f, days in ((old, 7.1), (new, 6.9)):
            f.write_text("{}")
            os.utime(f, (time.time() - days * 86400,) * 2)
        gt.drop_old(self.cache)
        self.assertEqual([f.exists() for f in (old, new)], [False, True])


class Table:
    """Stands in for the database: a group_routes that knows the job's statements."""

    def __init__(self, rows=(), exists=True):
        self.rows, self.exists, self.saved, self.answer = list(rows), exists, list(rows), None

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        if "to_regclass" in sql:
            self.answer = [(self.exists,)]
        elif sql.startswith("SELECT season"):
            seasons = sorted({r["season"] for r in self.rows})
            self.answer = [(s, min(r["basis"] for r in self.rows if r["season"] == s), min(r["loaded_at"] for r in self.rows if r["season"] == s),
                            sum(r["season"] == s for r in self.rows)) for s in seasons]
        elif sql.startswith("DELETE"):
            self.rows = [r for r in self.rows if r["season"] != params[0]]
        else:
            raise AssertionError(sql)

    def executemany(self, sql, rows):
        assert sql.startswith("INSERT INTO group_routes (season, ") and sql.count("%s") == len(gt.COLUMNS), sql
        self.rows += [dict(zip(gt.COLUMNS, r)) for r in rows]

    def fetchone(self):
        return self.answer[0]

    def fetchall(self):
        return self.answer

    def commit(self):
        self.saved = list(self.rows)

    def rollback(self):
        self.rows = list(self.saved)

    def close(self):
        pass


def held(season, basis, days_ago, n):
    return [{"season": season, "basis": basis, "loaded_at": datetime.now(timezone.utc) - timedelta(days=days_ago), "dest": "%03d" % i} for i in range(n)]


class JobTest(unittest.TestCase):
    """main() as cron runs it, on 1 January 2027, with a provider that sends the
    same three destinations for every half-day."""

    def run_job(self, table, left=400, key="secret", fail=False):
        class Today(date):
            @classmethod
            def today(cls):
                return date(2027, 1, 1)
        asked, runs, said = [], [], []

        def fetch(path, k, tries=3):
            asked.append(path)
            if "/health/" in path:
                return {}, left
            if fail:
                raise gt.Refused("HTTP 500 " + "x" * 10)
            day = path.split("/")[5][:10]
            rows = [row("LH %d" % (700 + i), d) for i, d in enumerate(("HND", "NRT", "ICN"))]
            for r in rows:
                r["departure"]["scheduledTime"]["local"] = day + " 10:00+01:00"
            return {"departures": rows}, left
        db = types.ModuleType("lhlogging.db")
        db.get_connection = lambda: table
        db.log_batch_start = lambda conn, kind: runs.append([kind]) or len(runs) - 1
        db.log_batch_finish = lambda conn, run, stats: runs[run].append(stats)
        utils = types.ModuleType("lhlogging.utils")
        utils.setup_logging = lambda kind: types.SimpleNamespace(info=said.append, error=said.append)
        with tempfile.TemporaryDirectory() as tmp:
            config = types.ModuleType("lhlogging.config")
            config.LOG_DIR = tmp
            import lhlogging
            with mock.patch.dict(sys.modules, {"lhlogging.config": config, "lhlogging.db": db, "lhlogging.utils": utils}), \
                    mock.patch.multiple(lhlogging, create=True, config=config, db=db), \
                    mock.patch.multiple(gt, fetch=fetch, date=Today), mock.patch.object(gt.time, "sleep"), \
                    mock.patch.dict(os.environ, {"AERODATABOX_KEY": key}):
                status = gt.main([])
            kept = len(list(Path(tmp).rglob("*.json")))
        return types.SimpleNamespace(status=status, asked=asked, runs=runs, said=said, kept=kept)

    def test_a_first_load_fills_both_seasons_and_keeps_no_answer(self):
        table = Table()
        job = self.run_job(table)
        self.assertEqual(job.status, 0)
        self.assertEqual({(r["season"], r["basis"], r["week_start"]) for r in table.saved},
                         {("W26", "flown", date(2026, 12, 7)), ("S27", "planned", date(2027, 6, 7))})
        self.assertEqual(len(table.saved), 2 * 6 * 3)
        self.assertEqual(json.loads(table.saved[0]["aircraft"]), {"A350-900": 7})
        self.assertLess(datetime.now(timezone.utc) - table.saved[0]["loaded_at"], timedelta(minutes=1))
        self.assertEqual([r[0] for r in job.runs], ["group_timetable"] * 2)
        self.assertEqual([(r[1]["status"], r[1]["ok"]) for r in job.runs], [("ok", 18)] * 2)
        self.assertEqual(job.kept, 0)

    def test_nothing_is_asked_while_all_is_fresh(self):
        job = self.run_job(Table(held("W26", "flown", 27, 20) + held("S27", "planned", 27, 20)))
        self.assertEqual((job.status, job.asked, job.runs), (0, [], []))

    def test_only_what_is_due_is_loaded(self):
        table = Table(held("W26", "flown", 27, 20) + held("S27", "planned", 29, 20))
        self.run_job(table)
        self.assertEqual({r["season"]: len(r["dest"]) for r in table.saved if "week_start" in r}, {"S27": 3})

    def test_a_plan_gives_way_to_what_flew(self):
        now = datetime.now(timezone.utc)
        w26 = gt.season_at(date(2027, 1, 1))
        load = {"W26": {"basis": "planned", "loaded_at": now, "rows": 1}}
        self.assertEqual(gt.due(w26, date(2027, 1, 1), load, now), (date(2026, 12, 7), "flown"))
        load["W26"]["basis"] = "flown"
        self.assertIsNone(gt.due(w26, date(2027, 1, 1), load, now))

    def test_without_enough_units_it_waits_and_logs_no_run(self):
        job = self.run_job(Table(), left=12)
        self.assertEqual((job.status, job.runs, len(job.asked)), (0, [], 2))

    def test_without_a_key_or_the_table_it_does_nothing(self):
        self.assertEqual(self.run_job(Table(), key="").asked, [])
        self.assertEqual(self.run_job(Table(exists=False)).asked, [])

    def test_an_outage_keeps_the_old_routes(self):
        before = held("W26", "flown", 30, 40) + held("S27", "planned", 30, 20)
        table = Table(before)
        job = self.run_job(table)                                        # 18 routes after 40: no timetable shrinks so
        self.assertEqual(sum(r["season"] == "W26" for r in table.saved), 40)
        self.assertEqual(sum(r["season"] == "S27" for r in table.saved), 18)
        self.assertEqual((job.status, job.runs[0][1]["status"], job.runs[1][1]["status"]), (1, "error", "ok"))

    def test_a_refusal_is_an_error_of_that_run(self):
        table = Table(held("W26", "flown", 30, 5))
        job = self.run_job(table, fail=True)
        self.assertEqual((job.status, [r[1]["status"] for r in job.runs], len(table.saved)), (1, ["error"] * 2, 5))


class KeyTest(unittest.TestCase):
    def test_the_key_never_shows_in_an_error(self):
        import io
        import urllib.error
        err = urllib.error.HTTPError("u", 403, "no", {}, io.BytesIO(b'{"message":"key s3cret is not subscribed"}'))
        with mock.patch.object(gt.urllib.request, "urlopen", side_effect=err), self.assertRaises(gt.Refused) as e:
            gt.fetch("/x", "s3cret")
        self.assertNotIn("s3cret", str(e.exception))


if __name__ == "__main__":
    unittest.main()
