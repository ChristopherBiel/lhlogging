"""
LHLogging dashboard: the monitor (start page) and the fleet-catching pages,
each an HTML shell plus the JSON endpoints it reads.
"""
import gzip
import json
import os
import random
import re
import threading
import time
import urllib.request
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg
import psycopg.rows
from dotenv import load_dotenv

import booking_model
import chassis
import fleet_sim
import leg_stats
import monitor_stats
import photos
import warm
from flask import (
    Flask,
    Response,
    abort,
    jsonify,
    redirect,
    request,
    send_from_directory,
)

load_dotenv()

app = Flask(__name__)

DB_CONNECT = dict(
    host=os.environ.get("DB_HOST", "db"),
    port=int(os.environ.get("DB_PORT", "5432")),
    dbname=os.environ.get("DB_NAME", "lhlogging"),
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"],
)


def _db():
    return psycopg.connect(**DB_CONNECT, autocommit=True)


def _q(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def _q1(conn, sql, params=None):
    rows = _q(conn, sql, params)
    return rows[0][0] if rows else None


# ── Faceplate design system ──────────────────────────────────────────
# Vendored verbatim under dashboard/ from github:ChristopherBiel/faceplate at
# the tag v3.0.0: dist/ with its MANIFEST.sha256 (so `faceplate check` can prove
# the copy has not drifted), fonts.css with fonts/, and the checker in bin/.
# Never edit any of it -- a modified vendored copy makes the project agree with
# itself while diverging from the brand.
#
# Applied at the project level: LH·Fleet's own name and glyph lead every page,
# sage is the accent, and Christopher's signature stands in the footer. The
# pages share one chassis (chassis.py), which declares the site's one intensity.
#
# Only what the pages link is served: the two stylesheets and the web fonts
# (chassis.ASSETS). The package also carries LaTeX, KiCad and the logo set; the
# tree keeps them (MANIFEST covers every shipped file), the route does not hand
# them out.
@app.route("/faceplate/<path:filename>")
def faceplate_asset(filename):
    f = chassis.asset(filename)
    if f is None:
        abort(404)
    return send_from_directory(f.parent, f.name, max_age=86400)


@app.route("/favicon.svg")
def favicon_svg():
    return send_from_directory(app.static_folder, "favicon.svg", max_age=86400)


# A stylesheet or script the chassis links carries ?v=<newest mtime of the
# page's files> (chassis.page), so its URL changes whenever its content does:
# the browser may keep it for a year without asking again. An airframe photo
# carries a hash of its bytes the same way. Unversioned files keep their own
# headers.
@app.after_request
def _cache_versioned(resp):
    if (request.args.get("v") and request.path.startswith(("/static/", "/faceplate/", "/photos/"))
            and resp.status_code in (200, 304)):
        resp.headers["Cache-Control"] = "public, max-age=31536000, immutable"
    return resp


# JSON and pages go out gzipped: the Schedule's 246 KB is 23 KB so, for about
# 2 ms of packing. Static files pass through as they are; they are cached.
_GZIP_TYPES = {"application/json", "text/html"}


@app.after_request
def _gzip(resp):
    if (resp.mimetype not in _GZIP_TYPES or resp.status_code != 200
            or resp.direct_passthrough or "Content-Encoding" in resp.headers):
        return resp
    resp.vary.add("Accept-Encoding")
    body = resp.get_data()
    if request.accept_encodings["gzip"] and len(body) >= 1024:
        resp.set_data(gzip.compress(body, 6))
        resp.headers["Content-Encoding"] = "gzip"
    return resp


# ── Monitor (the start page) ────────────────────────────────────────
# How the site runs (which collector runs read what, and what that leaves
# known) and the big picture of what it has logged. monitor_stats.py owns the
# queries and everything computed from their rows; this only runs them, in two
# parts kept warm (warm.py): the status moves with every collector run (1.3 s
# a build, every five minutes), the figures and totals scan weeks of flights
# and every lookup (1.5 s, every quarter-hour).
def _mon_build(names, build):
    def run(conn):
        with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
            rows = {}
            for name in names:
                cur.execute(monitor_stats.QUERIES[name])
                rows[name] = cur.fetchall()
        return build(rows, datetime.now(timezone.utc))
    return run


_MON_PARTS = {
    "collector": warm.Payload(300, _mon_build(
        ("runs", "lookups", "known", "collectors"),
        lambda rows, now: monitor_stats.collector(rows, now, _INSIGHT_FAMILIES)), _db),
    "data": warm.Payload(900, _mon_build(
        ("hubs", "use", "ledger"),
        lambda rows, now: monitor_stats.data(rows, now, _INSIGHT_FAMILIES)), _db),
}


@app.route("/api/monitor")
def api_monitor():
    """The start page's payload. A part that cannot be built is named under
    `errors` and left out, so one failing query costs a figure, not the page.
    `generated` is when the status was built: the stamp stands beside it."""
    out = {}
    for name, part in _MON_PARTS.items():
        try:
            out.update(part.get())
        except Exception as e:
            out.setdefault("errors", {})[name] = str(e)
    built = next((p.ts for p in _MON_PARTS.values() if p.data is not None), time.time())
    out["generated"] = datetime.fromtimestamp(built, timezone.utc).isoformat()
    return jsonify(out), (503 if len(out.get("errors", {})) == len(_MON_PARTS) else 200)


# The page on the chassis: the lead stands in the markup, static/js/home.js
# fills it and appends the sections. A literal, like every page spec, so that
# the preview tools can read it without importing Flask (see _PAGES).
_HOME = {
    "title": "LH Fleet Monitor",
    "current": "/",
    "styles": ("figure.css", "home.css"),
    "scripts": ("page.js", "figure.js", "home.js"),
    "main": """\
    <section class="fp-sec fp-sec--lead">
      <div class="fp-sec__label"><div class="lead-label">
        <p class="fp-label">FLT-MON &middot; How the site runs</p>
        <div id="state"></div>
      </div></div>
      <div class="fp-sec__body">
        <h1 class="fp-display">Monitor</h1>
        <div id="status"><p class="fp-status state state--wait">Loading</p></div>
      </div>
    </section>""",
}


# ── Legal Pages ─────────────────────────────────────────────────────
# Statutory text, in German: one numbered section per heading. In Faceplate's
# colour code these pages are terracotta, what stands apart from the main work;
# every other section names a field, so that neighbours differ.

_IMPRESSUM = {
    "title": "Impressum | LH Fleet",
    "current": None,
    "lang": "de",
    "main": """\
    <section class="fp-sec fp-sec--lead">
      <div class="fp-sec__label"><div class="lead-label"><p class="fp-label">Legal</p></div></div>
      <div class="fp-sec__body"><h1 class="fp-display">Impressum</h1></div>
    </section>
    <section class="fp-sec fp-sec--terra">
      <header class="fp-sec__label"><span class="fp-index">01</span><h2 class="fp-sec__title">Angaben gem&auml;&szlig; &sect; 5 TMG</h2></header>
      <div class="fp-sec__body"><div class="prose"><p>Christopher Biel<br>Leopoldstr. 48<br>80802 M&uuml;nchen</p></div></div>
    </section>
    <section class="fp-sec fp-sec--terra fp-sec--tint">
      <header class="fp-sec__label"><span class="fp-index">02</span><h2 class="fp-sec__title">Kontakt</h2></header>
      <div class="fp-sec__body"><div class="prose"><p>E-Mail: info@biels.net</p></div></div>
    </section>""",
}

_DATENSCHUTZ = {
    "title": "Datenschutzerkl\u00e4rung | LH Fleet",
    "current": None,
    "lang": "de",
    "main": """\
    <section class="fp-sec fp-sec--lead">
      <div class="fp-sec__label"><div class="lead-label"><p class="fp-label">Legal</p></div></div>
      <div class="fp-sec__body"><h1 class="fp-display">Datenschutz&shy;erkl&auml;rung</h1></div>
    </section>
    <section class="fp-sec fp-sec--terra">
      <header class="fp-sec__label"><span class="fp-index">01</span><h2 class="fp-sec__title">Verantwortlicher</h2></header>
      <div class="fp-sec__body"><div class="prose"><p>Christopher Biel, Leopoldstr. 48, 80802 M&uuml;nchen</p></div></div>
    </section>
    <section class="fp-sec fp-sec--terra fp-sec--tint">
      <header class="fp-sec__label"><span class="fp-index">02</span><h2 class="fp-sec__title">Erhebung und Verarbeitung personenbezogener Daten</h2></header>
      <div class="fp-sec__body"><div class="prose"><p>Diese Website erhebt, speichert und verarbeitet keine personenbezogenen Daten
ihrer Besucher. Es werden keine Cookies gesetzt, keine Analyse- oder Tracking-Tools
eingesetzt und keine Daten an Dritte weitergegeben &ndash; mit Ausnahme des in
Abschnitt 5 beschriebenen, nur auf Ihren Klick geladenen Flugzeugfotos von
planespotters.net.</p></div></div>
    </section>
    <section class="fp-sec fp-sec--terra">
      <header class="fp-sec__label"><span class="fp-index">03</span><h2 class="fp-sec__title">Server-Logfiles</h2></header>
      <div class="fp-sec__body"><div class="prose"><p>Beim Zugriff auf diese Website werden m&ouml;glicherweise durch den
Hosting-Provider technische Daten (z.&nbsp;B. IP-Adresse, Zeitpunkt des Zugriffs)
in Server-Logfiles gespeichert. Diese Daten werden nicht mit anderen Datenquellen
zusammengef&uuml;hrt und nach kurzer Zeit gel&ouml;scht.</p></div></div>
    </section>
    <section class="fp-sec fp-sec--terra fp-sec--tint">
      <header class="fp-sec__label"><span class="fp-index">04</span><h2 class="fp-sec__title">Lokaler Speicher im Browser</h2></header>
      <div class="fp-sec__body"><div class="prose"><p>Einstellungen, die Sie selbst vornehmen &ndash; etwa die Flugzeuge, f&uuml;r die
Sie auf &bdquo;Catch a Tail&ldquo; eine Buchung planen, oder ausgeblendete Flugzeugtypen
im Flugplan &ndash; werden ausschlie&szlig;lich im lokalen Speicher (localStorage) Ihres
Browsers abgelegt, damit sie beim n&auml;chsten Besuch wieder da sind. Sie werden
nicht an diesen Server oder Dritte &uuml;bertragen und lassen sich jederzeit &uuml;ber
die Browsereinstellungen l&ouml;schen.</p></div></div>
    </section>
    <section class="fp-sec fp-sec--terra">
      <header class="fp-sec__label"><span class="fp-index">05</span><h2 class="fp-sec__title">Flugzeugfotos</h2></header>
      <div class="fp-sec__body"><div class="prose"><p>Die Fotos auf den Flugzeugseiten (/airframe) stammen von Wikimedia
Commons und stehen unter freien Lizenzen; Urheber und Lizenz stehen jeweils unter
dem Foto. Dieser Server hat sie vorab abgerufen und liefert sie selbst aus. Ihr
Browser stellt daf&uuml;r keine Verbindung zu Wikimedia her.</p>
<p>Gibt es dort kein geeignetes Foto eines Flugzeugs, kann stattdessen eines von
planespotters.net angezeigt werden. Es wird erst geladen, wenn Sie auf
&bdquo;Show photo&ldquo; klicken. Erst dann ruft Ihr Browser das Bild direkt bei
planespotters.net ab und &uuml;bermittelt dabei technisch bedingt Ihre IP-Adresse an
deren Betreiber. Ohne diesen Klick findet keine Verbindung zu planespotters.net statt.
F&uuml;r die dortige Verarbeitung gilt die Datenschutzerkl&auml;rung von
planespotters.net.</p></div></div>
    </section>
    <section class="fp-sec fp-sec--terra fp-sec--tint">
      <header class="fp-sec__label"><span class="fp-index">06</span><h2 class="fp-sec__title">Ihre Rechte</h2></header>
      <div class="fp-sec__body"><div class="prose"><p>Sie haben das Recht auf Auskunft, Berichtigung, L&ouml;schung und
Einschr&auml;nkung der Verarbeitung Ihrer personenbezogenen Daten gem&auml;&szlig;
der DSGVO. Da wir keine personenbezogenen Daten erheben, fallen in der Regel keine
solchen Daten an.</p></div></div>
    </section>""",
}


# ── Legacy analysis pages → /insights (predictive model retired) ────


@app.route("/analysis")
def analysis():
    return redirect("/insights?type=A388", code=302)


@app.route("/analysis-747")
def analysis_747():
    return redirect("/insights?type=B748", code=302)


# ── Fleet Database ─────────────────────────────────────────────────


@app.route("/api/fleet")
def api_fleet():
    try:
        conn = _db()
    except Exception as e:
        return jsonify({"error": str(e)}), 503

    try:
        rows = _q(
            conn,
            """
            SELECT a.icao24, a.registration, a.aircraft_type, a.aircraft_subtype,
                   a.is_active, a.first_seen_date::text, a.last_seen_date::text,
                   COUNT(f.id)::int AS total_flights,
                   COUNT(f.id) FILTER (WHERE f.flight_date >= CURRENT_DATE - 7)::int AS flights_7d,
                   MAX(f.flight_date)::text AS last_flight,
                   a.needs_review,
                   EXISTS (
                       SELECT 1 FROM positions p
                       WHERE p.icao24 = a.icao24
                         AND p.captured_at >= NOW() - INTERVAL '5 minutes'
                   ) AS currently_tracking
            FROM aircraft a
            LEFT JOIN flights f ON f.icao24 = a.icao24
            GROUP BY a.id
            ORDER BY a.registration
            """,
        )
        aircraft = [
            {
                "icao24": r[0].strip(),
                "registration": r[1].strip() if r[1] else "",
                "aircraft_type": (r[2] or "").strip(),
                "aircraft_subtype": (r[3] or "").strip(),
                "is_active": r[4],
                "first_seen": r[5],
                "last_seen": r[6],
                "total_flights": r[7],
                "flights_7d": r[8],
                "last_flight": r[9],
                "needs_review": r[10],
                "currently_tracking": r[11],
            }
            for r in rows
        ]
        # Collect distinct types for filter dropdown
        types = sorted({a["aircraft_type"] for a in aircraft if a["aircraft_type"]})
    except Exception as e:
        conn.close()
        return jsonify({"error": str(e)}), 500

    conn.close()
    return jsonify({"aircraft": aircraft, "types": types})


@app.route("/api/fleet/<icao24>")
def api_fleet_detail(icao24):
    icao24 = icao24.strip().lower()
    try:
        conn = _db()
    except Exception as e:
        return jsonify({"error": str(e)}), 503

    try:
        # Aircraft info
        rows = _q(
            conn,
            """
            SELECT icao24, registration, aircraft_type, aircraft_subtype,
                   is_active, first_seen_date::text, last_seen_date::text,
                   airline_iata, needs_review
            FROM aircraft WHERE icao24 = %s
            """,
            (icao24,),
        )
        if not rows:
            conn.close()
            return jsonify({"error": "Aircraft not found"}), 404
        r = rows[0]
        info = {
            "icao24": r[0].strip(),
            "registration": (r[1] or "").strip(),
            "aircraft_type": (r[2] or "").strip(),
            "aircraft_subtype": (r[3] or "").strip(),
            "is_active": r[4],
            "first_seen": r[5],
            "last_seen": r[6],
            "airline_iata": (r[7] or "").strip(),
            "needs_review": r[8],
        }

        # Flight stats (only count flights with known departure)
        info["total_flights"] = _q1(
            conn,
            "SELECT COUNT(*) FROM flights WHERE icao24 = %s"
            " AND departure_airport_icao IS NOT NULL AND NOT needs_review",
            (icao24,),
        )
        info["flights_7d"] = _q1(
            conn,
            "SELECT COUNT(*) FROM flights WHERE icao24 = %s AND flight_date >= CURRENT_DATE - 7"
            " AND departure_airport_icao IS NOT NULL AND NOT needs_review",
            (icao24,),
        )
        info["flights_30d"] = _q1(
            conn,
            "SELECT COUNT(*) FROM flights WHERE icao24 = %s AND flight_date >= CURRENT_DATE - 30"
            " AND departure_airport_icao IS NOT NULL AND NOT needs_review",
            (icao24,),
        )

        # Recent flights (last 100, only with known departure)
        rows = _q(
            conn,
            """
            SELECT callsign, departure_airport_icao, arrival_airport_icao,
                   first_seen, last_seen, duration_minutes, flight_date::text
            FROM flights
            WHERE icao24 = %s
              AND departure_airport_icao IS NOT NULL
            ORDER BY first_seen DESC
            LIMIT 100
            """,
            (icao24,),
        )
        flights = [
            {
                "callsign": (r[0] or "").strip(),
                "dep": (r[1] or "").strip(),
                "arr": (r[2] or "").strip() if r[2] else "",
                "first_seen": r[3].isoformat() if r[3] else None,
                "last_seen": r[4].isoformat() if r[4] else None,
                "duration": r[5],
                "date": r[6],
                "pending": r[2] is None,
            }
            for r in rows
        ]

        # Top routes
        rows = _q(
            conn,
            """
            SELECT COALESCE(departure_airport_icao, '?') || '-' || COALESCE(arrival_airport_icao, '?') AS route,
                   COUNT(*) AS cnt
            FROM flights
            WHERE icao24 = %s
              AND departure_airport_icao IS NOT NULL
              AND arrival_airport_icao IS NOT NULL
              AND NOT needs_review
            GROUP BY route
            ORDER BY cnt DESC
            LIMIT 20
            """,
            (icao24,),
        )
        routes = [{"route": r[0].strip(), "count": r[1]} for r in rows]

        # Flights per day last 30 days
        rows = _q(
            conn,
            """
            SELECT flight_date::text, COUNT(*)
            FROM flights
            WHERE icao24 = %s AND flight_date >= CURRENT_DATE - 29
              AND NOT needs_review
            GROUP BY flight_date ORDER BY flight_date
            """,
            (icao24,),
        )
        daily = [{"date": r[0], "count": r[1]} for r in rows]

    except Exception as e:
        conn.close()
        return jsonify({"error": str(e)}), 500

    conn.close()
    return jsonify({"info": info, "flights": flights, "routes": routes, "daily": daily})


_FLEET = {
    "title": "Fleet DB | LH Fleet",
    "current": "/fleet",
    "styles": ("fleet.css",),
    "scripts": ("page.js", "fleet.js"),
    # One table is the page, so its section carries no index and no title, and
    # its filters stand in the lead.
    "main": """\
    <section class="fp-sec fp-sec--lead">
      <div class="fp-sec__label"><div class="lead-label">
        <p class="fp-label">Fleet DB &middot; Aircraft registry</p>
      </div></div>
      <div class="fp-sec__body">
        <h1 class="fp-display">Fleet DB</h1>
        <div id="state"><p class="fp-status state state--wait">Loading</p></div>
        <div class="filters" id="filters" hidden>
          <input class="input" type="search" id="search" placeholder="Search the fleet" aria-label="Search by registration, ICAO24, type or model">
          <select class="input" id="type-filter" aria-label="Type"><option value="">All types</option></select>
          <div class="fp-seg" id="status-filter" role="group" aria-label="Status">
            <button type="button" class="is-on" aria-pressed="true" data-status="all">All</button>
            <button type="button" aria-pressed="false" data-status="active">Active</button>
            <button type="button" aria-pressed="false" data-status="retired">Retired</button>
            <button type="button" aria-pressed="false" data-status="tracking">Tracking</button>
          </div>
          <div class="fp-seg"><button type="button" id="review-filter" aria-pressed="false">Needs review</button></div>
          <span id="count"></span>
        </div>
      </div>
    </section>
    <section class="fp-sec sec--wide" id="aircraft" aria-label="Aircraft" hidden>
      <div class="fp-sec__body">
        <table class="table table--page fleet">
          <thead>
            <tr id="table-head">
              <th data-key="registration">Reg <i>&#9650;</i></th>
              <th data-key="icao24">ICAO24 <i>&#9650;</i></th>
              <th data-key="aircraft_type">Type <i>&#9650;</i></th>
              <th data-key="aircraft_subtype">Model <i>&#9650;</i></th>
              <th data-key="is_active">Status <i>&#9650;</i></th>
              <th data-key="total_flights" class="num">Flights <i>&#9650;</i></th>
              <th data-key="flights_7d" class="num">7 d <i>&#9650;</i></th>
              <th data-key="last_flight">Last flight <i>&#9650;</i></th>
              <th data-key="first_seen">First seen <i>&#9650;</i></th>
            </tr>
          </thead>
          <tbody id="table-body"></tbody>
        </table>
        <p class="empty" id="none" hidden>No aircraft match these filters.</p>
      </div>
    </section>""",
}

_FLEET_DETAIL = {
    "title": "Aircraft | LH Fleet",
    "current": "/fleet",
    "styles": ("fleet-detail.css",),
    "scripts": ("page.js", "fleet-detail.js"),
    "main": """\
    <section class="fp-sec fp-sec--lead">
      <div class="fp-sec__label"><div class="lead-label">
        <a class="lead-back" href="/fleet">&larr; Fleet DB</a>
        <p class="fp-label">Aircraft</p>
        <div id="state"></div>
      </div></div>
      <div class="fp-sec__body">
        <h1 class="fp-display" id="reg">&nbsp;</h1>
        <p class="fp-lede" id="lede"></p>
        <div id="figures"><p class="fp-status state state--wait">Loading</p></div>
        <ul class="fp-links" id="links"></ul>
      </div>
    </section>""",
}


# ── Admin Interface ────────────────────────────────────────────────

ADMIN_PATH_PREFIX = os.environ.get("ADMIN_PATH_PREFIX", "").strip().strip("/")


def _db_dict():
    """Connection returning dict rows for JSON-friendly results."""
    return psycopg.connect(**DB_CONNECT, autocommit=True, row_factory=psycopg.rows.dict_row)


def _serialize_row(row):
    """Convert a dict row to JSON-safe types."""
    from datetime import date as _date
    out = {}
    for k, v in row.items():
        if isinstance(v, datetime):
            out[k] = v.isoformat()
        elif isinstance(v, _date):
            out[k] = v.isoformat()
        elif isinstance(v, str):
            out[k] = v.strip()
        else:
            out[k] = v
    return out


if ADMIN_PATH_PREFIX:
    _pfx = f"/{ADMIN_PATH_PREFIX}"

    # ── Aircraft API ──────────────────────────────────────────────

    @app.route(f"{_pfx}/api/aircraft")
    def admin_aircraft_list():
        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            search = request.args.get("search", "").strip()
            type_filter = request.args.get("type", "").strip()
            status = request.args.get("status", "").strip()
            needs_review = request.args.get("needs_review", "").strip()

            sql = """
                SELECT icao24, registration, aircraft_type, aircraft_subtype,
                       airline_iata, is_active, needs_review,
                       first_seen_date, last_seen_date,
                       created_at, updated_at
                FROM aircraft WHERE 1=1
            """
            params = []

            if search:
                sql += " AND (icao24 ILIKE %s OR registration ILIKE %s OR aircraft_subtype ILIKE %s)"
                params += [f"%{search}%", f"%{search}%", f"%{search}%"]
            if type_filter:
                sql += " AND aircraft_type = %s"
                params.append(type_filter)
            if status == "active":
                sql += " AND is_active = TRUE"
            elif status == "retired":
                sql += " AND is_active = FALSE"
            if needs_review == "true":
                sql += " AND needs_review = TRUE"

            sql += " ORDER BY registration"

            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = cur.fetchall()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        return jsonify({"aircraft": [_serialize_row(r) for r in rows]})

    @app.route(f"{_pfx}/api/aircraft/<icao24>")
    def admin_aircraft_get(icao24):
        icao24 = icao24.strip().lower()
        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM aircraft WHERE icao24 = %s", (icao24,)
                )
                row = cur.fetchone()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        if not row:
            return jsonify({"error": "not found"}), 404
        return jsonify(_serialize_row(row))

    @app.route(f"{_pfx}/api/aircraft/<icao24>", methods=["PUT"])
    def admin_aircraft_update(icao24):
        icao24 = icao24.strip().lower()
        data = request.get_json(force=True)
        allowed = {"registration", "aircraft_type", "aircraft_subtype", "airline_iata", "needs_review"}
        fields = {k: v for k, v in data.items() if k in allowed}
        if not fields:
            return jsonify({"error": "no valid fields to update"}), 400

        sets = ", ".join(f"{k} = %s" for k in fields)
        vals = list(fields.values())
        vals.append(icao24)

        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"UPDATE aircraft SET {sets}, updated_at = NOW() WHERE icao24 = %s RETURNING *",
                    vals,
                )
                row = cur.fetchone()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        if not row:
            return jsonify({"error": "not found"}), 404
        return jsonify(_serialize_row(row))

    @app.route(f"{_pfx}/api/aircraft", methods=["POST"])
    def admin_aircraft_create():
        data = request.get_json(force=True)
        icao24 = (data.get("icao24") or "").strip().lower()
        registration = (data.get("registration") or "").strip().upper()
        if not icao24 or not registration:
            return jsonify({"error": "icao24 and registration are required"}), 400

        aircraft_type = (data.get("aircraft_type") or "").strip().upper() or None
        aircraft_subtype = (data.get("aircraft_subtype") or "").strip() or None
        airline_iata = (data.get("airline_iata") or "LH").strip().upper()

        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO aircraft (icao24, registration, aircraft_type, aircraft_subtype, airline_iata)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (icao24, registration, aircraft_type, aircraft_subtype, airline_iata),
                )
                row = cur.fetchone()
        except psycopg.errors.UniqueViolation:
            conn.close()
            return jsonify({"error": f"aircraft {icao24} already exists"}), 409
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        return jsonify(_serialize_row(row)), 201

    @app.route(f"{_pfx}/api/aircraft/<icao24>", methods=["DELETE"])
    def admin_aircraft_delete(icao24):
        icao24 = icao24.strip().lower()
        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                # Check for flights
                cur.execute("SELECT COUNT(*) AS cnt FROM flights WHERE icao24 = %s", (icao24,))
                cnt = cur.fetchone()["cnt"]
                if cnt > 0:
                    conn.close()
                    return jsonify({"error": f"cannot delete: {cnt} flights reference this aircraft"}), 409
                cur.execute("DELETE FROM aircraft WHERE icao24 = %s RETURNING icao24", (icao24,))
                row = cur.fetchone()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        if not row:
            return jsonify({"error": "not found"}), 404
        return jsonify({"deleted": icao24})

    @app.route(f"{_pfx}/api/aircraft/<icao24>/retire", methods=["POST"])
    def admin_aircraft_retire(icao24):
        icao24 = icao24.strip().lower()
        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE aircraft SET is_active = FALSE, last_seen_date = CURRENT_DATE, updated_at = NOW()
                    WHERE icao24 = %s RETURNING *
                    """,
                    (icao24,),
                )
                row = cur.fetchone()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        if not row:
            return jsonify({"error": "not found"}), 404
        return jsonify(_serialize_row(row))

    @app.route(f"{_pfx}/api/aircraft/<icao24>/reactivate", methods=["POST"])
    def admin_aircraft_reactivate(icao24):
        icao24 = icao24.strip().lower()
        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE aircraft SET is_active = TRUE, last_seen_date = NULL, updated_at = NOW()
                    WHERE icao24 = %s RETURNING *
                    """,
                    (icao24,),
                )
                row = cur.fetchone()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        if not row:
            return jsonify({"error": "not found"}), 404
        return jsonify(_serialize_row(row))

    # ── Flight API ────────────────────────────────────────────────

    @app.route(f"{_pfx}/api/flights")
    def admin_flights_list():
        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            icao24 = request.args.get("icao24", "").strip()
            callsign = request.args.get("callsign", "").strip()
            dep = request.args.get("dep", "").strip()
            arr = request.args.get("arr", "").strip()
            date_from = request.args.get("date_from", "").strip()
            date_to = request.args.get("date_to", "").strip()
            needs_review = request.args.get("needs_review", "").strip()
            page = int(request.args.get("page", "1"))
            per_page = min(int(request.args.get("per_page", "50")), 200)

            sql = """
                SELECT f.id, f.icao24, f.callsign,
                       f.departure_airport_icao, f.arrival_airport_icao,
                       f.first_seen, f.last_seen,
                       f.flight_date, f.duration_minutes, f.needs_review,
                       a.registration, a.aircraft_type
                FROM flights f
                JOIN aircraft a ON a.icao24 = f.icao24
                WHERE 1=1
            """
            count_sql = "SELECT COUNT(*) AS cnt FROM flights f WHERE 1=1"
            params = []
            count_params = []

            if icao24:
                clause = " AND f.icao24 = %s"
                sql += clause
                count_sql += clause
                params.append(icao24.lower())
                count_params.append(icao24.lower())
            if callsign:
                clause = " AND f.callsign ILIKE %s"
                sql += clause
                count_sql += clause
                params.append(f"%{callsign}%")
                count_params.append(f"%{callsign}%")
            if dep:
                clause = " AND f.departure_airport_icao = %s"
                sql += clause
                count_sql += clause
                params.append(dep.upper())
                count_params.append(dep.upper())
            if arr:
                clause = " AND f.arrival_airport_icao = %s"
                sql += clause
                count_sql += clause
                params.append(arr.upper())
                count_params.append(arr.upper())
            if date_from:
                clause = " AND f.flight_date >= %s"
                sql += clause
                count_sql += clause
                params.append(date_from)
                count_params.append(date_from)
            if date_to:
                clause = " AND f.flight_date <= %s"
                sql += clause
                count_sql += clause
                params.append(date_to)
                count_params.append(date_to)
            if needs_review == "true":
                clause = " AND f.needs_review = TRUE"
                sql += clause
                count_sql += clause

            sql += " ORDER BY f.first_seen DESC LIMIT %s OFFSET %s"
            params += [per_page, (page - 1) * per_page]

            with conn.cursor() as cur:
                cur.execute(count_sql, count_params)
                total = cur.fetchone()["cnt"]
                cur.execute(sql, params)
                rows = cur.fetchall()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        return jsonify({
            "flights": [_serialize_row(r) for r in rows],
            "total": total,
            "page": page,
            "per_page": per_page,
            "pages": (total + per_page - 1) // per_page if per_page else 1,
        })

    @app.route(f"{_pfx}/api/flights/<int:flight_id>")
    def admin_flight_get(flight_id):
        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT f.*, a.registration, a.aircraft_type, a.aircraft_subtype
                    FROM flights f
                    JOIN aircraft a ON a.icao24 = f.icao24
                    WHERE f.id = %s
                    """,
                    (flight_id,),
                )
                row = cur.fetchone()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        if not row:
            return jsonify({"error": "not found"}), 404
        return jsonify(_serialize_row(row))

    @app.route(f"{_pfx}/api/flights/<int:flight_id>", methods=["PUT"])
    def admin_flight_update(flight_id):
        data = request.get_json(force=True)
        allowed = {"callsign", "departure_airport_icao", "arrival_airport_icao", "needs_review"}
        fields = {k: v for k, v in data.items() if k in allowed}
        if not fields:
            return jsonify({"error": "no valid fields to update"}), 400

        sets = ", ".join(f"{k} = %s" for k in fields)
        vals = list(fields.values())
        vals.append(flight_id)

        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"UPDATE flights SET {sets} WHERE id = %s RETURNING *",
                    vals,
                )
                row = cur.fetchone()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        if not row:
            return jsonify({"error": "not found"}), 404
        return jsonify(_serialize_row(row))

    @app.route(f"{_pfx}/api/flights", methods=["POST"])
    def admin_flight_create():
        data = request.get_json(force=True)
        icao24 = (data.get("icao24") or "").strip().lower()
        first_seen = data.get("first_seen")
        last_seen = data.get("last_seen")
        if not icao24 or not first_seen or not last_seen:
            return jsonify({"error": "icao24, first_seen, and last_seen are required"}), 400

        callsign = (data.get("callsign") or "").strip().upper() or None
        dep = (data.get("departure_airport_icao") or "").strip().upper() or None
        arr = (data.get("arrival_airport_icao") or "").strip().upper() or None

        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                # Verify aircraft exists
                cur.execute("SELECT 1 FROM aircraft WHERE icao24 = %s", (icao24,))
                if not cur.fetchone():
                    conn.close()
                    return jsonify({"error": f"aircraft {icao24} not found"}), 404
                cur.execute(
                    """
                    INSERT INTO flights (icao24, callsign, departure_airport_icao, arrival_airport_icao, first_seen, last_seen)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (icao24, callsign, dep, arr, first_seen, last_seen),
                )
                row = cur.fetchone()
        except psycopg.errors.UniqueViolation:
            conn.close()
            return jsonify({"error": "flight with this icao24 + first_seen already exists"}), 409
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        return jsonify(_serialize_row(row)), 201

    @app.route(f"{_pfx}/api/flights/<int:flight_id>", methods=["DELETE"])
    def admin_flight_delete(flight_id):
        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM flights WHERE id = %s RETURNING id", (flight_id,))
                row = cur.fetchone()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        if not row:
            return jsonify({"error": "not found"}), 404
        return jsonify({"deleted": flight_id})

    # ── Autocomplete helpers ──────────────────────────────────────

    @app.route(f"{_pfx}/api/airports")
    def admin_airports_search():
        q = request.args.get("q", "").strip().upper()
        if len(q) < 2:
            return jsonify({"airports": []})
        try:
            conn = _db_dict()
        except Exception as e:
            return jsonify({"error": str(e)}), 503

        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT icao_code, name FROM airports WHERE icao_code LIKE %s OR name ILIKE %s LIMIT 20",
                    (f"{q}%", f"%{q}%"),
                )
                rows = cur.fetchall()
        except Exception as e:
            conn.close()
            return jsonify({"error": str(e)}), 500

        conn.close()
        return jsonify({"airports": [_serialize_row(r) for r in rows]})

    # ── Admin HTML ────────────────────────────────────────────────

    # The admin on the chassis. Not in _PAGES: it exists only under its secret
    # path, which the page hands to static/js/admin.js.
    _ADMIN = {
        "title": "LH Admin",
        "current": None,
        "styles": ("admin.css",),
        "scripts": ("admin.js",),
        "main": """\
    <section class="fp-sec fp-sec--lead" id="admin" data-prefix="{{prefix}}">
      <div class="fp-sec__label"><div class="lead-label">
        <p class="fp-label">Admin &middot; Fleet editor</p>
      </div></div>
      <div class="fp-sec__body">
        <h1 class="fp-display">Admin</h1>
        <div class="filters"><div class="fp-seg" id="tabs" role="group" aria-label="What to edit">
          <button type="button" class="is-on" aria-pressed="true" data-tab="aircraft" onclick="switchTab('aircraft')">Aircraft</button>
          <button type="button" aria-pressed="false" data-tab="flights" onclick="switchTab('flights')">Flights</button>
        </div></div>
        <p class="fp-body">The registry and the flight log, edited by hand: click a cell to correct it in place.</p>
      </div>
    </section>
    <section class="fp-sec sec--wide" id="tab-aircraft">
      <header class="fp-sec__label">
        <h2 class="fp-sec__title">Aircraft</h2>
        <div class="fp-sec__note filters">
          <input class="input" id="ac-search" type="search" placeholder="ICAO24, registration, subtype" aria-label="Search aircraft" oninput="debounce(loadAircraft,300)()">
          <select class="input" id="ac-type" aria-label="Type" onchange="loadAircraft()"><option value="">All types</option></select>
          <select class="input" id="ac-status" aria-label="Status" onchange="loadAircraft()">
            <option value="">All status</option>
            <option value="active">Active</option>
            <option value="retired">Retired</option>
          </select>
          <span class="review-toggle" id="ac-review" role="checkbox" aria-checked="false" tabindex="0"><span class="box"></span>Needs review</span>
          <button class="fp-btn fp-btn--solid" type="button" onclick="showAddAircraft()">+ Aircraft</button>
        </div>
      </header>
      <div class="fp-sec__body">
        <table class="table table--page admin">
          <thead><tr>
            <th>ICAO24</th><th>Reg</th><th>Type</th><th>Subtype</th><th>Airline</th>
            <th>Status</th><th>Review</th><th>Actions</th>
          </tr></thead>
          <tbody id="ac-body"></tbody>
        </table>
        <div class="count" id="ac-count"></div>
      </div>
    </section>
    <section class="fp-sec fp-sec--ink sec--wide" id="tab-flights" hidden>
      <header class="fp-sec__label">
        <h2 class="fp-sec__title">Flights</h2>
        <div class="fp-sec__note filters">
          <input class="input" id="fl-icao24" type="search" placeholder="ICAO24" aria-label="ICAO24" oninput="debounce(loadFlights,300)()">
          <input class="input" id="fl-callsign" type="search" placeholder="Callsign" aria-label="Callsign" oninput="debounce(loadFlights,300)()">
          <input class="input" id="fl-dep" type="search" placeholder="Dep" aria-label="Departure airport" oninput="debounce(loadFlights,300)()">
          <input class="input" id="fl-arr" type="search" placeholder="Arr" aria-label="Arrival airport" oninput="debounce(loadFlights,300)()">
          <input class="input" id="fl-from" type="date" aria-label="From date" onchange="loadFlights()">
          <input class="input" id="fl-to" type="date" aria-label="To date" onchange="loadFlights()">
          <span class="review-toggle" id="fl-review" role="checkbox" aria-checked="false" tabindex="0"><span class="box"></span>Review</span>
          <button class="fp-btn fp-btn--solid" type="button" onclick="showAddFlight()">+ Flight</button>
        </div>
      </header>
      <div class="fp-sec__body">
        <table class="table table--page admin">
          <thead><tr>
            <th>Date</th><th>ICAO24</th><th>Reg</th><th>Callsign</th>
            <th>Dep</th><th>Arr</th><th>Dep time</th><th>Arr time</th>
            <th>Dur</th><th>Review</th><th>Actions</th>
          </tr></thead>
          <tbody id="fl-body"></tbody>
        </table>
        <div class="pagination" id="fl-pagination"></div>
      </div>
    </section>
    <div class="dialog-bg" id="modal-ac">
      <div class="dialog" role="dialog" aria-modal="true" aria-labelledby="modal-ac-title">
        <h2 class="dialog__title" id="modal-ac-title">Add aircraft</h2>
        <label for="m-ac-icao24">ICAO24 (hex)</label>
        <input class="input" id="m-ac-icao24" maxlength="6" placeholder="3c6752">
        <label for="m-ac-reg">Registration</label>
        <input class="input" id="m-ac-reg" maxlength="10" placeholder="D-AIXX">
        <label for="m-ac-type">Type (ICAO code)</label>
        <input class="input" id="m-ac-type" maxlength="10" placeholder="A359">
        <label for="m-ac-subtype">Subtype</label>
        <input class="input" id="m-ac-subtype" maxlength="50" placeholder="Airbus A350-941">
        <label for="m-ac-airline">Airline IATA</label>
        <input class="input" id="m-ac-airline" maxlength="3" placeholder="LH" value="LH">
        <div class="dialog-actions">
          <button class="fp-btn" type="button" onclick="closeModal('modal-ac')">Cancel</button>
          <button class="fp-btn fp-btn--solid" type="button" id="modal-ac-save" onclick="saveAircraft()">Add</button>
        </div>
      </div>
    </div>
    <div class="dialog-bg" id="modal-fl">
      <div class="dialog" role="dialog" aria-modal="true" aria-labelledby="modal-fl-title">
        <h2 class="dialog__title" id="modal-fl-title">Add flight</h2>
        <label for="m-fl-icao24">ICAO24</label>
        <input class="input" id="m-fl-icao24" maxlength="6" placeholder="3c6752">
        <label for="m-fl-callsign">Callsign</label>
        <input class="input" id="m-fl-callsign" maxlength="10" placeholder="DLH400">
        <label for="m-fl-dep">Departure airport (ICAO)</label>
        <input class="input" id="m-fl-dep" maxlength="4" placeholder="EDDF">
        <label for="m-fl-arr">Arrival airport (ICAO)</label>
        <input class="input" id="m-fl-arr" maxlength="4" placeholder="KJFK">
        <label for="m-fl-first">First seen (UTC)</label>
        <input class="input" id="m-fl-first" type="datetime-local">
        <label for="m-fl-last">Last seen (UTC)</label>
        <input class="input" id="m-fl-last" type="datetime-local">
        <div class="dialog-actions">
          <button class="fp-btn" type="button" onclick="closeModal('modal-fl')">Cancel</button>
          <button class="fp-btn fp-btn--solid" type="button" onclick="saveFlight()">Add</button>
        </div>
      </div>
    </div>
    <p id="toast" class="toast" style="opacity:0"></p>""".replace("{{prefix}}", ADMIN_PATH_PREFIX),
    }

    @app.route(f"{_pfx}/")
    def admin_page():
        return chassis.page(**_ADMIN)


# ── Upcoming schedule (Lufthansa FIS observations) ─────────────────

# Canonical fleet types (from the aircraft table) → short Gantt labels.
_CANON_SHORT = {"B748": "748", "A388": "388", "B788": "788", "B789": "789",
                "B78X": "78X", "A359": "359", "A35K": "35K"}
# Only these airframe types are shown on the schedule, /book and (as families,
# _INSIGHT_FAMILIES) /insights. Since 2026-11-07 the 747-8 and the A380 only:
# the collector reads no 787 or A350 for now (flightstatus/plan.py, POOLS). To
# show them again, turn their pools on and add "B788", "B789", "B78X", "A359",
# "A35K" here (the not-yet-delivered variants too, so they appear the day the
# collector first sees one) and their families to _INSIGHT_FAMILIES.
_SCHEDULE_TYPES = ("B748", "A388")
# how the pages name them, where they say why a tail is not shown
_SCHEDULE_FLEETS = "the 747-8 and the A380"
# Furthest flight date (days from today) the upcoming-flight pages show a
# published tail for: BOOK_HORIZON_DAYS, the day every tier is read to, unless
# BOOK_HORIZON_BY_TYPE names the fleet. FIS publishes tails out to D+9 and the
# 22:00 pulse probes D+5..D+9 for the 747-8 and A380. Scored 2026-10-13
# (tools/benchmark_ranking.py, docs/booking_model.md): with the tail published
# there, the flight ranked first for a tail in D+5..D+9 is one it flies 65% of
# the time against 27% without (A380), 25% against 9% (747-8) — so those two
# are shown as far as they are read, and a tail beyond BOOK_HORIZON_DAYS is
# labelled "pencilled". Since 2026-11-01 the collector reads by pool
# (flightstatus/plan.py): the A350 Allegris to D+9 as well
# (BOOK_HORIZON_ALLEGRIS: an A350 flight sold with the Allegris cabin), the
# 787 and the other A350 to D+4, the A350 Frankfurt not at all; since
# 2026-11-07 the 747-8 and the A380 only (_SCHEDULE_TYPES). The Schedule's
# gantt keeps BOOK_HORIZON_DAYS for every fleet unless asked for more
# (/api/schedule?days=9): nine days on its axis would halve its scale.
BOOK_HORIZON_DAYS = int(os.environ.get("BOOK_HORIZON_DAYS", "4"))


def _horizons(spec):
    """'B748=9,A388=9' -> {'B748': 9, 'A388': 9}; what does not parse is left out."""
    out = {}
    for part in (spec or "").split(","):
        ftype, _, days = part.partition("=")
        if ftype.strip() and days.strip().isdigit():
            out[ftype.strip().upper()] = int(days)
    return out


BOOK_HORIZON_BY_TYPE = _horizons(os.environ.get("BOOK_HORIZON_BY_TYPE", "B748=9,A388=9"))
BOOK_HORIZON_ALLEGRIS = int(os.environ.get("BOOK_HORIZON_ALLEGRIS", "9"))
_HORIZON_MAX_DAYS = max([BOOK_HORIZON_DAYS, BOOK_HORIZON_ALLEGRIS, *BOOK_HORIZON_BY_TYPE.values()])
_A350 = ("A359", "A35K")


def _horizon_days(ftype, allegris=False):
    """The last day ahead a fleet's tails are shown for; an A350 with the
    Allegris cabin (`allegris`) is read as far as the 747-8 and the A380."""
    days = BOOK_HORIZON_BY_TYPE.get(ftype, BOOK_HORIZON_DAYS)
    return max(days, BOOK_HORIZON_ALLEGRIS) if allegris and ftype in _A350 else days


# A look older than this is no publication any more. Every day a page shows is
# read at least once a day, so an older look means its reader failed — and a
# stale tail is a much worse bet than its lead says (an A380 five days out:
# 83% held when the look was under 6 hours old, 47% past 18). It also keeps
# the one look the 787/A350 get at D+5..D+8 for the timetable
# (flightstatus: FIS_TIMETABLE_OFFSETS) from standing in for the far pass at
# D+4 on a day that pass fails.
_LOOK_MAX_AGE = timedelta(hours=36)


def _shown(leg, today=None):
    """Whether the pages show the tail published on `leg`: its flight day lies
    within its fleet's horizon and the look behind it is recent."""
    seen = leg.get("latest_observed_at")
    reach = _horizon_days(leg["fleet_type"], leg.get("allegris"))
    return (leg["flight_date"] <= (today or date.today()) + timedelta(days=reach)
            and seen is not None and datetime.now(timezone.utc) - seen <= _LOOK_MAX_AGE)


# German hub airports (all share the Frankfurt timezone) used to anchor each
# leg onto a single Frankfurt-local clock.
_DE_HUBS = {"FRA", "MUC", "DUS", "BER", "HAM", "STR", "CGN", "NUE", "LEJ", "TXL"}


def _iso_dur_min(s):
    """Parse an ISO-8601 duration like 'PT12H40M' / 'PT2H' / 'PT55M' to minutes."""
    if not s or not s.startswith("PT"):
        return None
    h = m = 0
    num = ""
    for ch in s[2:]:
        if ch.isdigit():
            num += ch
        elif ch == "H":
            h, num = int(num or 0), ""
        elif ch == "M":
            m, num = int(num or 0), ""
    return h * 60 + m


_BERLIN = ZoneInfo("Europe/Berlin")

# ICAO (ADS-B) → IATA (FIS), for the LH widebody network, so actual legs match
# the planned ones. Unmapped codes fall back to the ICAO string.
_ICAO_IATA = {
    "EDDF": "FRA", "EDDM": "MUC", "KEWR": "EWR", "KJFK": "JFK", "KLAX": "LAX",
    "KSFO": "SFO", "KIAD": "IAD", "KBOS": "BOS", "KORD": "ORD", "KMIA": "MIA",
    "KIAH": "IAH", "KDEN": "DEN", "KSEA": "SEA", "KDFW": "DFW", "KATL": "ATL",
    "KCLT": "CLT", "CYYZ": "YYZ", "CYVR": "YVR", "RJTT": "HND", "RJAA": "NRT",
    "VIDP": "DEL", "VABB": "BOM", "ZBAA": "PEK", "ZBAD": "PKX", "ZSPD": "PVG",
    "VHHH": "HKG", "WSSS": "SIN", "RKSI": "ICN", "RPLL": "MNL", "VTBS": "BKK",
    "SAEZ": "EZE", "SBGR": "GRU", "SBGL": "GIG", "FAOR": "JNB", "OMDB": "DXB",
    "OTHH": "DOH", "MMMX": "MEX", "SKBO": "BOG", "SEQM": "UIO", "SPJC": "LIM",
    "SCEL": "SCL", "HECA": "CAI", "LTFM": "IST", "OERK": "RUH",
}


def _icao_to_iata(code):
    code = (code or "").strip().upper()
    return _ICAO_IATA.get(code, code)


def _seen_at(icao):
    """The airport ADS-B saw a flight leave or reach, as IATA; None where it did
    not (stored as NULL or "UNKN": still airborne, or no reception there)."""
    code = _icao_to_iata(icao)
    return None if code in ("", "UNKN") else code


def _route_endpoints(conn):
    """callsign -> {endpoint ICAOs} from flight_routes; {} if the table is absent
    (migration 004 not yet applied) so stitching degrades to a no-op."""
    try:
        rows = _q(conn, "SELECT btrim(callsign), departure_airport_icao, "
                        "arrival_airport_icao FROM flight_routes")
    except Exception:
        return {}
    out = {}
    for cs, dep, arr in rows:
        s = {(c or "").strip() for c in (dep, arr)}
        out[cs] = s - {"", "UNKN"}
    return out


def _stitch_phantom_legs(legs, endpoints):
    """Collapse consecutive same-callsign legs split by a phantom waypoint —
    leg1.arr == leg2.dep where that airport is NOT an endpoint of the callsign's
    reference route (the on_ground cruise-snap signature). Returns a new list;
    the merged leg keeps leg1's dep/start and takes leg2's arr/end. Defensive
    read-time mirror of the detector fix, so phantom splits never reach the
    plan-vs-actual overlay even before backfill catches them.

    Each leg is a dict with cs / dep / arr (ICAO) and start / end.
    """
    if not legs:
        return legs
    out = [dict(legs[0])]
    for leg in legs[1:]:
        prev = out[-1]
        cs = (leg.get("cs") or "").strip()
        shared = (prev.get("arr") or "").strip()
        ep = endpoints.get(cs)
        if (cs and cs == (prev.get("cs") or "").strip() and shared
                and shared == (leg.get("dep") or "").strip()
                and ep is not None and shared not in ep):
            prev["arr"] = leg.get("arr")
            prev["end"] = leg.get("end")
        else:
            out.append(dict(leg))
    return out


def _digits(s):
    return "".join(c for c in (s or "") if c.isdigit())


# Every leg of a flight of several (LH568 FRA-LOS-SSG, a diversion) as
# [[dep, arr, dep_sched, arr_sched, duration], ...] — the projection the leg
# layer reads too (flightstatus SEGMENTS_SQL); NULL for the usual single leg.
_SEGMENTS_SQL = """CASE WHEN jsonb_typeof(o.raw->'legs') = 'array' THEN
             CASE WHEN jsonb_array_length(o.raw->'legs') > 1 THEN (
               SELECT jsonb_agg(jsonb_build_array(
                        l->'departure'->>'departureAirport', l->'arrival'->>'arrivalAirport',
                        l->'departure'->>'departureScheduledTime',
                        l->'arrival'->>'arrivalScheduledTime', l->>'flightDuration') ORDER BY i)
               FROM jsonb_array_elements(o.raw->'legs') WITH ORDINALITY AS t(l, i)) END
           END"""


def _fis_wall(s):
    """A FIS time string ('2026-10-06T11:50:00.000+0000': the airport's wall
    clock stamped +0000) -> that aware datetime; None when absent."""
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z"):
        try:
            return datetime.strptime(s or "", fmt)
        except ValueError:
            pass
    return None


def _iso_or_none(dt):
    return dt.isoformat() if dt else None


def _segment_bars(segs):
    """A multi-leg flight's legs on the Frankfurt clock: [(dep, arr, start, end,
    dep_t, arr_t, duration_min)], dep_t / arr_t the local clocks FIS gives.
    Those carry no offset, but each leg's block time and the ground time at
    each stop (one airport, one clock) fix the legs relative to each other,
    and the first end at a German hub fixes them on the Frankfurt clock. None
    when a time is missing (the caller then draws the first leg alone)."""
    parsed = [(dep, arr, _fis_wall(ds), _fis_wall(ars), _iso_dur_min(dur))
              for dep, arr, ds, ars, dur in segs]
    if any(dt is None or at is None or dur is None for _, _, dt, at, dur in parsed):
        return None
    offs, t = [], 0.0
    for i, (_, _, dt, _, dur) in enumerate(parsed):
        if i:
            t += max(0.0, (dt - parsed[i - 1][3]).total_seconds() / 60.0)
        offs.append((t, t + dur))
        t += dur
    base = parsed[0][2]
    for (dep, arr, dt, at, _), (td, ta) in zip(parsed, offs):
        if dep in _DE_HUBS:
            base = dt - timedelta(minutes=td)
            break
        if arr in _DE_HUBS:
            base = at - timedelta(minutes=ta)
            break
    return [(dep, arr, base + timedelta(minutes=td), base + timedelta(minutes=ta), dt, at, dur)
            for (dep, arr, dt, at, dur), (td, ta) in zip(parsed, offs)]


def _berlin_fake_utc(dt):
    """Convert a true-UTC datetime to Frankfurt wall-clock, then re-stamp it as
    UTC — so ADS-B actuals plot on the same fake-UTC axis as the FIS bars."""
    if dt is None:
        return None
    return dt.astimezone(_BERLIN).replace(tzinfo=timezone.utc)


# ── Reassignment stability + booking confidence ───────────────────────
# How often the tail published L days before departure still holds as the
# flight nears, mined from the nightly FIS snapshots. Powers the /book
# confidence chip and the schedule-reliability insights. Small data → always
# carry n and fall back route → type → overall. Validated offline by
# tools/reassignment_stability.py (identical scoring logic).
_STAB_TTL_S = 600
_STAB_MIN_N = 10  # below this a slice is too thin to trust on its own → fall back
_stab_cache = {"ts": 0.0, "data": None}


def _stab_rates1(bucket):
    return {lead: {"p": sum(h) / len(h), "n": len(h)} for lead, h in bucket.items() if h}


def _stab_rates2(bucket):
    out = defaultdict(dict)
    for (key, lead), h in bucket.items():
        if h:
            out[key][lead] = {"p": sum(h) / len(h), "n": len(h)}
    return dict(out)


# ── Allegris cabin detection ───────────────────────────────────────────
# FIS reports aircraftInfo.allegris per observation (kept in `raw`). A tail
# counts as Allegris if any recent observation says so: retrofits only ever
# add the cabin, and the rare one-off false (a glitchy short-haul leg) is
# ignored. Derived at read time from raw — no migration, and it backfills
# from the start of collection. Kept warm (warm.py), rebuilt hourly: a cabin
# changes with a retrofit, not by the minute.
_ALLEGRIS = warm.Payload(3600, lambda conn: frozenset(r[0] for r in _q(conn, """
    SELECT DISTINCT btrim(registration)
    FROM flight_status_observations
    WHERE found AND registration IS NOT NULL
      AND (raw->'aircraftInfo'->>'allegris')::boolean
      AND observed_at >= NOW() - INTERVAL '45 days'
""")), _db)


def _allegris_tails(conn):
    """Registrations whose cabin is Allegris per recent FIS payloads."""
    try:
        return _ALLEGRIS.get(conn)
    except Exception:
        return frozenset()  # an unmarked cabin beats a 500 mid-request


# ── Cabin configuration ────────────────────────────────────────────────
# FIS also reports aircraftInfo.seatConfig per observation (kept in `raw`),
# e.g. "F8C80E32M244" = First 8 / Business (C) 80 / Premium Eco (E) 32 /
# Economy (M) 244; absent cabins are simply omitted. It describes the FLIGHT:
# the same 747-8 is C88E32M244 to Bengaluru (no First on that route). A tail's
# physical cabin is therefore the layout it is most often published with; a
# flight's own layout lives on its leg (fis_legs.seat_config, migration 012).
_SEAT_RE = re.compile(r"([FCEM])(\d+)")


def _parse_seat_config(s):
    """'F8C80E32M244' -> {'F':8,'C':80,'E':32,'M':244}; None when unknown."""
    cabins = {k: int(v) for k, v in _SEAT_RE.findall(s or "")}
    return cabins or None


def _build_cabins(conn):
    """A tail's physical cabin and sub-fleet code: the (seatConfig,
    aircraftSubType) pair it is most often published with over the last 45
    days (latest breaks ties, so a refit takes over as it becomes the
    majority). Taking the pair keeps the two consistent — a far-out plan can
    briefly carry another type's equipment fields (D-ABTK, a 747-400, showed
    74H/C88 for LH422 on 2026-09-21)."""
    rows = _q(conn, """
        SELECT DISTINCT ON (reg) reg, seat, sub FROM (
            SELECT btrim(registration) AS reg, raw->'aircraftInfo'->>'seatConfig' AS seat,
                   raw->'aircraftInfo'->>'aircraftSubType' AS sub,
                   count(*) AS n, max(observed_at) AS last
            FROM flight_status_observations
            WHERE found AND registration IS NOT NULL
              AND raw->'aircraftInfo'->>'seatConfig' IS NOT NULL
              AND observed_at >= NOW() - INTERVAL '45 days'
            GROUP BY 1, 2, 3
        ) x
        ORDER BY reg, n DESC, last DESC
    """)
    return {"map": {r[0]: r[1] for r in rows}, "sub": {r[0]: r[2] for r in rows if r[2]}}


# kept warm like the Allegris tails, rebuilt hourly
_CABINS = warm.Payload(3600, _build_cabins, _db)


def _cabins(conn):
    try:
        return _CABINS.get(conn)
    except Exception:
        return {"map": {}, "sub": {}}  # an unknown cabin beats a 500 mid-request


def _cabin_configs(conn):
    """Registration -> its physical cabin (seatConfig string)."""
    return _cabins(conn)["map"]


def _tail_subtypes(conn):
    """Registration -> its physical sub-fleet code (FIS aircraftSubType)."""
    return _cabins(conn)["sub"]


# ── Seat maps (aeroLOPA, link only) ────────────────────────────────────
# FIS's aircraftSubType names the cabin version, and aeroLOPA's Lufthansa
# pages follow the same codes. Checked 2026-10-06 against their published seat
# counts: 388 = 8F 78J 52W 371M ("2014 cabin"), 38A = 8F 68J 52W 371M ("2026
# cabin"), 789 = Allegris 28J 28W 231M, 78S = 26J 21W 247M, 35S = 30J 26W 262M.
# A code not listed (e.g. a new delivery) falls back to the airline index.
_AEROLOPA = "https://www.aerolopa.com/"
_AEROLOPA_SLUGS = {
    "74H": "lh-74h-m", "74P": "lh-74p-m", "744": "lh-744-m",
    "359": "lh-359", "35P": "lh-35p", "35S": "lh-35s",
    "343": "lh-343", "346": "lh-346-1",
    "388": "lh-388-m", "38A": "lh-388-2-m",
    "789": "lh-789-2", "78S": "lh-789-1",
}


def _seat_map(sub_type):
    """{code, url} of the aeroLOPA seat map for a sub-fleet code (index if unknown)."""
    code = (sub_type or "").strip().upper()
    return {"code": code or None, "url": _AEROLOPA + _AEROLOPA_SLUGS.get(code, "lh"),
            "exact": code in _AEROLOPA_SLUGS}


def _reassignment_stability(conn):
    """{'overall': {lead:{p,n}}, 'type'|'route'|'tail': {key:{lead:{p,n}}}}.

    'final' assignment = the closest-to-departure snapshot per flight; for each
    earlier lead we score whether that lead's tail equals the final tail. Type
    is resolved via the aircraft table (ICAO code), not the raw FIS string.
    Cached for _STAB_TTL_S so the per-request cost stays flat.
    """
    nowts = datetime.now(timezone.utc).timestamp()
    if _stab_cache["data"] is not None and nowts - _stab_cache["ts"] < _STAB_TTL_S:
        return _stab_cache["data"]

    rows = _q(conn, """
        SELECT o.flight_date, o.airline, o.flight_number, o.observed_date,
               btrim(o.registration), a.aircraft_type,
               o.dep_airport_iata, o.arr_airport_iata
        FROM flight_status_observations o
        LEFT JOIN aircraft a ON a.registration = o.registration
        WHERE o.found AND o.registration IS NOT NULL
        ORDER BY o.observed_at
    """)
    groups = defaultdict(dict)  # (fdate, airline, fnum) -> {lead: snap}
    # Rows come ordered by observed_at, so with several passes per day
    # (migration 009) the last write per lead below is the day's latest view.
    for fdate, airline, fnum, obs, reg, atype, dep, arr in rows:
        lead = (fdate - obs).days
        if lead < 0:
            continue
        groups[(fdate, airline, fnum)][lead] = {
            "reg": reg, "type": _CANON_SHORT.get(atype, atype) or "?",
            "route": f"{dep or '?'}-{arr or '?'}",
        }

    overall, by_type, by_route, by_tail = (defaultdict(list) for _ in range(4))
    for snaps in groups.values():
        if len(snaps) < 2:
            continue
        fl = min(snaps)
        final = snaps[fl]
        for lead, s in snaps.items():
            if lead <= fl:
                continue
            held = s["reg"] == final["reg"]
            overall[lead].append(held)
            by_type[(final["type"], lead)].append(held)
            by_route[(final["route"], lead)].append(held)
            by_tail[(final["reg"], lead)].append(held)

    data = {
        "overall": _stab_rates1(overall),
        "type": _stab_rates2(by_type),
        "route": _stab_rates2(by_route),
        "tail": _stab_rates2(by_tail),
    }
    _stab_cache.update(ts=nowts, data=data)
    return data


def _hold_probability(stab, lead, route, short_type, min_n=_STAB_MIN_N):
    """Most specific stability cell with enough support: route → type → overall.
    Returns {'p','n','basis','lead'} or None when no data covers this lead."""
    cell = (stab["route"].get(route) or {}).get(lead)
    if cell and cell["n"] >= min_n:
        return {**cell, "basis": "route", "lead": lead}
    cell = (stab["type"].get(short_type) or {}).get(lead)
    if cell and cell["n"] >= min_n:
        return {**cell, "basis": "type", "lead": lead}
    cell = stab["overall"].get(lead)
    if cell:
        return {**cell, "basis": "overall", "lead": lead}
    return None


def _latest_assignments(conn, *, reg=None, dep=None, arr=None,
                        date_from=None, date_to=None, types=_SCHEDULE_TYPES):
    """Latest nightly snapshot per upcoming flight, optionally filtered to a tail
    (its *current* assignment) or a route — dep/arr take a single IATA code or a
    list of alternatives. The DISTINCT ON collapses to the newest snapshot first,
    then reg/route filter on that — so a flight reassigned away from a tail no
    longer shows under it. Ordered by scheduled departure."""
    inner = ["o.found", "o.registration IS NOT NULL", "o.dep_scheduled IS NOT NULL",
             "o.flight_date >= CURRENT_DATE", "o.flight_date <= CURRENT_DATE + %s"]
    params = [BOOK_HORIZON_DAYS]
    if date_from:
        inner.append("o.flight_date >= %s"); params.append(date_from)
    if date_to:
        inner.append("o.flight_date <= %s"); params.append(date_to)
    if types:
        inner.append("a.aircraft_type = ANY(%s)"); params.append(list(types))
    outer = []
    if reg:
        outer.append("reg = %s"); params.append(reg)
    if dep:
        outer.append("dep = ANY(%s)"); params.append([dep] if isinstance(dep, str) else list(dep))
    if arr:
        outer.append("arr = ANY(%s)"); params.append([arr] if isinstance(arr, str) else list(arr))
    outer_sql = (" WHERE " + " AND ".join(outer)) if outer else ""
    sql = f"""
        WITH latest AS (
            SELECT DISTINCT ON (o.flight_date, o.flight_number)
                o.flight_date AS fdate, o.airline, o.flight_number AS fnum,
                btrim(o.registration) AS reg, a.aircraft_type AS atype,
                o.dep_airport_iata AS dep, o.arr_airport_iata AS arr,
                o.dep_scheduled, o.arr_scheduled, o.overall_status
            FROM flight_status_observations o
            LEFT JOIN aircraft a ON a.registration = o.registration
            WHERE {" AND ".join(inner)}
            ORDER BY o.flight_date, o.flight_number, o.observed_at DESC
        )
        SELECT fdate, airline, fnum, reg, atype, dep, arr,
               dep_scheduled, arr_scheduled, overall_status
        FROM latest{outer_sql}
        ORDER BY dep_scheduled
    """
    return _q(conn, sql, params)


# ── Booking model over the leg layer (fis_legs, migration 010) ──────────
# P(target tail operates a flight) and the published tail's hold rate, from
# booking_model.py — the same code tools/benchmark_booking.py scores
# walk-forward. Everything here is None/legacy while migration 010 isn't
# applied: /book then keeps the day-lead stability chip above.
_MODEL_TTL_S = 600
_MODEL_HISTORY_DAYS = booking_model.HISTORY_WEEKS * 7 + booking_model.VALIDATION_DAYS + 3
_model_cache = {"ts": 0.0, "stats": None, "legs": None, "sims": {}, "ahead": [], "absent": set()}
_model_lock = threading.Lock()
# Planner date range: default and cap, in days from today.
PLAN_DEFAULT_DAYS = 14
PLAN_MAX_DAYS = 21
# How far ahead the model's plan index reads published flights (FIS: D+9).
_PLAN_AHEAD_DAYS = 10

_LEG_SQL = """
    SELECT flight_date, airline, flight_number, dep_iata, arr_iata, dep_sched_local,
           arr_sched_local, dep_utc, fleet_type, truth_tail, cancelled, latest_tail,
           latest_status, latest_observed_at, first_lead_h, timeline, duration_min,
           {cabin}, {segments}
    FROM fis_legs
"""
_leg_cols_cache = {"cabin": None, "segments": None}


def _leg_sql(conn):
    """The fis_legs SELECT, with the sold-layout columns once migration 012 is
    in and the legs of multi-leg flights once 013 is."""
    if not _leg_cols_cache["cabin"]:
        _leg_cols_cache["cabin"] = _q1(conn, """
            SELECT count(*) = 2 FROM information_schema.columns
            WHERE table_name = 'fis_legs' AND column_name IN ('seat_config', 'allegris')""")
    if not _leg_cols_cache["segments"]:
        _leg_cols_cache["segments"] = _q1(conn, """
            SELECT count(*) = 1 FROM information_schema.columns
            WHERE table_name = 'fis_legs' AND column_name = 'segments'""")
    return _LEG_SQL.format(
        cabin="seat_config, allegris" if _leg_cols_cache["cabin"] else "NULL, NULL",
        segments="segments" if _leg_cols_cache["segments"] else "NULL")


def _leg_from_row(r):
    (fdate, airline, fnum, dep, arr, dep_l, arr_l, dep_utc, ftype, truth, cancelled,
     latest, lstatus, lobs, first_lead, timeline, duration, seat, alleg, segments) = r
    return {"flight_date": fdate, "airline": airline, "flight_number": fnum,
            "dep": dep, "arr": arr, "dep_local": dep_l, "arr_local": arr_l,
            "segments": segments,
            "duration_min": duration, "seat_config": seat, "allegris": alleg,
            "dep_utc": dep_utc, "fleet_type": ftype or "", "truth_tail": truth or "",
            # a truth in fis_legs has been seen, at the latest by the newest look
            "truth_seen": lobs if truth else None,
            "cancelled": bool(cancelled), "latest_tail": latest or "",
            "latest_status": lstatus or "", "latest_observed_at": lobs,
            "first_lead_h": first_lead, "timeline": timeline or []}


def _published(leg):
    """The tail on the flight right now, as the pages show it: the newest
    look's, unless that look was taken after departure (then the flight has
    flown, nothing to predict) or the flight lies beyond its fleet's horizon."""
    if (not leg["latest_tail"] or leg["dep_utc"] is None or leg["latest_observed_at"] is None
            or not _shown(leg)):
        return None
    return leg["latest_tail"] if leg["latest_observed_at"] < leg["dep_utc"] else None


# A lookup the feed answered with "no such flight" stores its (empty) answer in
# `raw`; a blocked one stores nothing (fetch_flightstatus.parse_flight, since
# 2026-10-13 — older rows cannot tell the two apart and are left out). The feed
# lists a flight from nine days before it leaves, and the last of a day leaves
# at 05:40 UTC on the day after, so only an answer given from 06:00 UTC on,
# eight days ahead, counts (flightstatus/plan.py, FINAL_NO_H: 186 h).
_ABSENT_SQL = """
    SELECT flight_date, flight_number FROM (
        SELECT DISTINCT ON (flight_date, flight_number) flight_date, flight_number, found
        FROM flight_status_observations
        WHERE airline = 'LH' AND flight_date >= CURRENT_DATE AND flight_date <= CURRENT_DATE + %s
          AND (found OR (raw IS NOT NULL AND (flight_date::timestamp AT TIME ZONE 'UTC')
                         - observed_at <= INTERVAL '186 hours'))
        ORDER BY flight_date, flight_number, observed_at DESC
    ) latest
    WHERE NOT found
"""


def _absent_flights(conn):
    """{(flight_date, flight_number)} the feed's latest answer has no flight
    for, among the days ahead. Empty on any error: the projection then simply
    keeps what it would have shown."""
    try:
        return {(r[0], r[1]) for r in _q(conn, _ABSENT_SQL, (_PLAN_AHEAD_DAYS,))}
    except Exception:
        return set()


def _build_model(conn):
    """Load the history legs and fit the model (~2 s); cache it. False while
    fis_legs is absent. The clash checks read every tail's plan, so the plan
    index also covers the flights FIS publishes ahead (any type)."""
    if not _q1(conn, "SELECT to_regclass('fis_legs') IS NOT NULL"):
        return False
    rows = _q(conn, _leg_sql(conn) + " WHERE flight_date >= CURRENT_DATE - %s"
                               " AND flight_date < CURRENT_DATE", (_MODEL_HISTORY_DAYS,))
    legs = [_leg_from_row(r) for r in rows]
    ahead = _upcoming_legs(conn, date_from=date.today(),
                           date_to=date.today() + timedelta(days=_PLAN_AHEAD_DAYS), types=None)
    absent = _absent_flights(conn)
    now = datetime.now(timezone.utc)
    stats = booking_model.build_stats(legs, now, plan=booking_model.PlanIndex(legs + ahead))
    _model_cache.update(ts=now.timestamp(), stats=stats, legs=legs, ahead=ahead, absent=absent,
                        sims=_simulate_fleets(stats, legs, ahead, now, absent))
    return True


def _simulate_fleets(stats, hist, ahead, now, absent=()):
    """fleet_sim results per fleet type it is enabled for (fleet_sim.SIM_TYPES,
    the fleets whose walk-forward it beat). The schedule: what FIS lists, plus
    the timetable projection for flights it does not list yet (the 787/A350
    tier is only looked up to D+4). A tail published beyond its fleet's
    horizon is withheld here as on the pages, or the simulation would move a
    number whose card says "not published yet". A failure leaves that fleet
    on p_target."""
    have = {(l["flight_date"], l["flight_number"]) for l in ahead}
    listed = [l if _shown(l) else booking_model.unpublished(l) for l in ahead]
    dates = [now.date() + timedelta(days=i) for i in range(fleet_sim.HORIZON.days + 2)]
    conn_hist = fleet_sim.connections(hist, now)
    sims = {}
    for ftype in fleet_sim.SIM_TYPES:
        if ftype not in _SCHEDULE_TYPES:       # a fleet the pages do not show
            continue
        projected = [l for l in booking_model.project_schedule(hist, dates, now, ftype=ftype,
                                                               ahead=ahead, absent=absent)
                     if (l["flight_date"], l["flight_number"]) not in have]
        try:
            sims[ftype] = fleet_sim.simulate(stats, listed + projected, now, ftype,
                                             fleet_sim.HORIZON, conn=conn_hist)
        except Exception:
            pass
    return sims


def _p_target(stats, target, leg, published=None, now=None):
    """P(target flies leg) as served: booking_model.p_target, sharpened by the
    fleet simulation for the fleets and lead times it covers (fleet_sim.p_fleet
    falls back to p_target everywhere else)."""
    res = (_model_cache.get("sims") or {}).get(leg.get("fleet_type"))
    if res is None:
        return booking_model.p_target(stats, target, leg, published=published, now=now)
    fleet = sorted(stats.fleet.get(leg.get("fleet_type")) or ())
    return fleet_sim.p_fleet(res, stats, target, leg, published=published, now=now, fleet=fleet)


def _plan_moved(legs):
    """Whether one of `legs` has another tail by now than in the plan the model
    was fitted on. The clash checks and the fleet simulation read that plan:
    right after a swap they still have the new tail on its old flight and call
    it out of place (22% where a fit on the new plan says 43%, and 46% flew)."""
    known = {booking_model.leg_key(l): l["latest_tail"] for l in _model_cache["ahead"]}
    return any(known.get(booking_model.leg_key(l), l["latest_tail"]) != l["latest_tail"] for l in legs)


def _booking_model(conn, legs=()):
    """(stats, history legs) for the booking model; (None, None) while fis_legs
    is absent. Normally served from the cache the warmer below keeps fresh;
    callers that find it cold together wait for one fit (_model_lock). With
    `legs`, a fit whose plan has other tails on them is not fresh either."""
    def fresh():
        nowts = datetime.now(timezone.utc).timestamp()
        return (_model_cache["stats"] is not None and nowts - _model_cache["ts"] < _MODEL_TTL_S
                and not _plan_moved(legs))
    if fresh():
        return _model_cache["stats"], _model_cache["legs"]
    with _model_lock:
        if fresh():
            return _model_cache["stats"], _model_cache["legs"]
        try:
            if not _build_model(conn):
                return None, None
        except Exception:
            pass  # stale beats a 500
    return _model_cache["stats"], _model_cache["legs"]


def _model_warmer():
    """Rebuild the model a minute before the cache would expire, so no visitor
    request pays the ~2 s fit. Failures just leave the request path to retry."""
    while True:
        try:
            conn = _db()
            try:
                with _model_lock:
                    _build_model(conn)
            finally:
                conn.close()
        except Exception:
            pass
        time.sleep(max(_MODEL_TTL_S - 60, 60))


if os.environ.get("BOOK_MODEL_WARMER", "1") == "1":
    threading.Thread(target=_model_warmer, name="model-warmer", daemon=True).start()


def _upcoming_legs(conn, *, reg=None, dep=None, arr=None, date_from=None, date_to=None,
                   types=_SCHEDULE_TYPES):
    """fis_legs counterpart of _latest_assignments: upcoming flights (today ..
    each fleet's horizon, or the given dates) as leg dicts, optionally only
    those a tail is currently published on (`reg`) or a route (dep/arr: IATA
    lists)."""
    where = ["flight_date >= %s", "flight_date <= %s", "dep_sched_local IS NOT NULL"]
    today = date.today()
    params = [date_from or today, date_to or today + timedelta(days=_HORIZON_MAX_DAYS)]
    if types:
        where.append("fleet_type = ANY(%s)"); params.append(list(types))
    if reg:
        where.append("latest_tail = %s"); params.append(reg)
    # a route matches a stop of a multi-leg flight too (LH568 FRA-LOS-SSG
    # serves FRA->LOS): the SQL lets such flights through, serves() decides
    sql = _leg_sql(conn)
    stop = ("segments IS NOT NULL OR " if _leg_cols_cache["segments"] else "")
    if dep:
        where.append("(" + stop + "dep_iata = ANY(%s))"); params.append(list(dep))
    if arr:
        where.append("(" + stop + "arr_iata = ANY(%s))"); params.append(list(arr))
    rows = _q(conn, sql + " WHERE " + " AND ".join(where) + " ORDER BY dep_utc", params)
    legs = [_leg_from_row(r) for r in rows]
    if date_to is None:
        legs = [l for l in legs if _shown(l, today)]
    if dep or arr:
        legs = [l for l in legs if booking_model.serves(l, dep, arr)]
    return legs


def _hold_chip(res):
    """booking_model result for the published tail -> the {p, n, basis, lead}
    shape the /book and /schedule chips read."""
    if not res or res.get("hold") is None:
        return None
    return {"p": res["p"], "n": res["hold_n"], "basis": res["hold_kind"],
            "lead": max(int(res["lead_h"] // 24), 0), "band": res["band"]}


def _published_hold(stats, leg):
    """The chip for the tail published on `leg`: how likely it is to fly it. The
    flight dialog says it, the Schedule draws it. None when no tail is."""
    pub = _published(leg)
    return _hold_chip(_p_target(stats, pub, leg, published=pub)) if pub else None


def _schedule_chances(conn):
    """{(flight_date, airline, flight_number): (tail, chance)} of the flights
    ahead: the published tail and how likely it is to fly it, in the whole
    percent its dialog shows. Empty without the model or on any error: the
    Schedule then draws its bars by how far ahead they are."""
    today = date.today()
    try:
        # from yesterday: a night flight home leaves on the day after its date
        legs = _upcoming_legs(conn, date_from=today - timedelta(days=1),
                              date_to=today + timedelta(days=_HORIZON_MAX_DAYS))
        stats, _hist = _booking_model(conn, legs)
    except Exception:
        return {}
    if stats is None:
        return {}
    holds = [(l, _published_hold(stats, l)) for l in legs]
    return {(l["flight_date"], l["airline"], l["flight_number"]): (l["latest_tail"], int(h["p"] * 100 + 0.5))
            for l, h in holds if h}


def _target_view(res):
    """booking_model result -> the JSON a card shows for the visitor's target."""
    return {"p": round(res["p"], 4), "regime": res["regime"], "why": res["why"],
            "lead_h": res["lead_h"], "share_n": res["share_n"], "share_k": res["share_k"],
            "hold": res["hold"], "hold_n": res["hold_n"], "band": res["band"]}


# The newest look of each flight day for the Schedule. The tail is the leg
# layer's where that is newer: a return leg's look stands in for its outbound
# (flightstatus/legs.py), which the collector mostly reads that way since
# 2026-11-01. The type filter comes after the newest look, so a flight that
# went to another type leaves the rows of this one. Two days back, because a
# night flight home lands a day after its flight date (LH459 from SFO) and the
# page shows the last 24 hours.
_SCHEDULE_SQL = """
    WITH latest AS (
        SELECT DISTINCT ON (o.flight_date, o.flight_number)
            o.flight_date, o.airline, o.flight_number, o.registration, o.observed_at, o.seed_type,
            o.dep_airport_iata, o.arr_airport_iata, o.dep_scheduled, o.arr_scheduled, o.overall_status,
            o.prev_airline, o.prev_flight_number, o.raw->'legs'->0->>'flightDuration' AS duration,
            {segments} AS segments
        FROM flight_status_observations o
        WHERE o.found AND o.registration IS NOT NULL AND o.dep_scheduled IS NOT NULL
          AND o.flight_date >= CURRENT_DATE - 2
          AND o.flight_date <= CURRENT_DATE + %s
        ORDER BY o.flight_date, o.flight_number, o.observed_at DESC
    ), shown AS (
        SELECT x.*, {tail} AS tail, {seen} AS seen
        FROM latest x {legs}
    )
    SELECT x.flight_date, x.airline, x.flight_number, x.tail, a.aircraft_type, a.icao24, x.seed_type,
           x.dep_airport_iata, x.arr_airport_iata, x.dep_scheduled, x.arr_scheduled, x.overall_status,
           x.prev_airline, x.prev_flight_number, x.duration, x.segments, x.seen
    FROM shown x
    JOIN aircraft a ON a.registration = x.tail
    WHERE a.aircraft_type = ANY(%s)
"""


def _schedule_sql(conn):
    with_legs = _q1(conn, "SELECT to_regclass('fis_legs') IS NOT NULL")
    return _SCHEDULE_SQL.format(
        segments=_SEGMENTS_SQL.strip().rstrip(","),
        tail=("COALESCE(CASE WHEN l.latest_observed_at > x.observed_at THEN NULLIF(l.latest_tail, '') END,"
              " x.registration)" if with_legs else "x.registration"),
        seen="GREATEST(x.observed_at, l.latest_observed_at)" if with_legs else "x.observed_at",
        legs=("LEFT JOIN fis_legs l ON l.flight_date = x.flight_date AND l.airline = x.airline"
              " AND l.flight_number = x.flight_number" if with_legs else ""))


_OVERLAY_WINDOW = timedelta(hours=8)  # how far a flight may start from its plan


def _overlay(slots, flights):
    """Plan against actual for one tail: give each planned leg that has begun
    (`slots`: num, dep, arr, start) the ADS-B flight that flew it as `act`, and
    mark that flight `used`.

    Flight numbers go first, over all of the tail's legs; only what they leave
    is paired by time (a tactical callsign hides the number), so that a leg
    that was not flown cannot take its neighbour's flight. A flight ADS-B did
    not see leaving (LH729 out of Shanghai) is paired by its number or not at
    all: its start is only where reception began.
    """
    for by_number in (True, False):
        for slot in slots:
            if "act" in slot:
                continue
            cands = [f for f in flights
                     if not f["used"] and abs(f["start"] - slot["start"]) <= _OVERLAY_WINDOW
                     and (_digits(f["cs"]) == slot["num"] if by_number else f["dep"])]
            if cands:
                act = (cands[0] if by_number
                       else min(cands, key=lambda f: abs(f["start"] - slot["start"])))
                act["used"] = True
                slot["act"] = act


def _as_planned(slot, act):
    """Whether the ADS-B flight `act` is the leg as planned. An end it was not
    seen at says nothing: without an arrival (still airborne, or landed out of
    reception) the flight number decides, without a departure the arrival."""
    if act["arr"] is None:
        return _digits(act["cs"]) == slot["num"]
    return act["arr"] == slot["arr"] and act["dep"] in (slot["dep"], None)


def _build_schedule(conn):
    """Per-airframe upcoming schedule from the latest FIS snapshot of each
    (flight_date, flight_number), grouped by tail for a Gantt timeline: every
    fleet as far as it is shown (_horizon_days); _schedule_view cuts it to the
    days a page asks for.

    Only the long-haul airframes (canonical type from the aircraft table) are
    returned. Bars are laid out on a single Frankfurt-local clock: each leg is
    anchored to its German-hub endpoint and sized by true flight duration, so
    both east- and westbound legs show their real length (no tz compression).
    A leg ahead carries the `chance` that its tail flies it, the number its
    dialog shows; one whose newest look is older than _LOOK_MAX_AGE is `stale`.
    """
    today = date.today()
    now_fake = datetime.now(_BERLIN).replace(tzinfo=timezone.utc)  # Berlin wall as fake-UTC
    now_utc = datetime.now(timezone.utc)
    win_start = now_fake - timedelta(hours=24)  # rolling last 24h of history
    rows = _q(conn, _schedule_sql(conn), (_HORIZON_MAX_DAYS, list(_SCHEDULE_TYPES)))
    swap_rows = _q(conn, """
        SELECT flight_date, flight_number
        FROM flight_status_observations
        WHERE found AND registration IS NOT NULL AND flight_date >= CURRENT_DATE - 2
        GROUP BY flight_date, flight_number
        HAVING COUNT(DISTINCT registration) > 1
    """)
    # Actual flights (ADS-B) for the shown fleet over the recent past.
    act_rows = _q(conn, """
        SELECT a.registration, f.callsign, f.departure_airport_icao,
               f.arrival_airport_icao, f.first_seen, f.last_seen
        FROM flights f JOIN aircraft a ON a.icao24 = f.icao24
        WHERE a.aircraft_type = ANY(%s)
          AND f.first_seen >= NOW() - INTERVAL '40 hours'
        ORDER BY a.registration, f.first_seen
    """, (list(_SCHEDULE_TYPES),))
    endpoints = _route_endpoints(conn)
    alleg = _allegris_tails(conn)
    cabins = _cabin_configs(conn)
    chances = _schedule_chances(conn)

    swapped = {(r[0], r[1]) for r in swap_rows}

    # Actual legs per registration, on the same fake-UTC (Berlin) axis. Stitch
    # phantom cruise-snap splits (A→phantom + phantom→B) back into one leg so the
    # plan-vs-actual overlay never shows a false "extra" bar / "deviation".
    raw_actuals = defaultdict(list)
    for reg, cs, dep_icao, arr_icao, fs, ls in act_rows:
        raw_actuals[reg].append({
            "cs": (cs or "").strip(), "dep": dep_icao, "arr": arr_icao,
            "start": _berlin_fake_utc(fs), "end": _berlin_fake_utc(ls),
        })
    actuals = defaultdict(list)
    for reg, legs in raw_actuals.items():
        # those not seen leaving are no half of a split, and come last
        for leg in (_stitch_phantom_legs([l for l in legs if l["dep"]], endpoints)
                    + [l for l in legs if not l["dep"]]):
            actuals[reg].append({
                "cs": leg["cs"], "dep": _seen_at(leg["dep"]), "arr": _seen_at(leg["arr"]),
                "start": leg["start"], "end": leg["end"], "used": False,
            })

    by_reg = defaultdict(list)
    begun = defaultdict(list)  # reg -> its legs whose planned departure is in the past
    types = {}
    icao24_by_reg = {}
    starts, ends = [], []
    for (fdate, airline, fnum, reg, atype, icao24, seed, dep0, arr0,
         dep_t0, arr_t0, fis_status, pa, pn, dur_iso, segs, seen) in rows:
        if (fdate - today).days > _horizon_days(atype, (reg or "").strip() in alleg):
            continue  # read further out than this fleet is shown
        # a flight of several legs (LH568 FRA-LOS-SSG) draws each of them
        bars = _segment_bars(segs) if segs and len(segs) > 1 else None
        if bars is None:
            dur = _iso_dur_min(dur_iso)
            # Frankfurt-local clock: anchor to the German endpoint, size by duration.
            if dur and dep0 in _DE_HUBS:
                start, end = dep_t0, dep_t0 + timedelta(minutes=dur)
            elif dur and arr0 in _DE_HUBS and arr_t0:
                start, end = arr_t0 - timedelta(minutes=dur), arr_t0
            else:
                start, end = dep_t0, (arr_t0 or dep_t0)
            bars = [(dep0, arr0, start, end, dep_t0, arr_t0, dur)]
        route = [bars[0][0]] + [b[1] for b in bars]
        tail, chance = chances.get((fdate, airline, fnum), (None, None))
        for seg, (dep, arr, start, end, dep_t, arr_t, dur) in enumerate(bars, 1):
            slot = {"num": fnum, "dep": dep, "arr": arr, "start": start, "leg": None}
            if start < now_fake:
                begun[reg].append(slot)
            if end < win_start:
                # Planned to end before the rolling 24h window: not drawn. Its
                # slot still claims its flight, which may have landed later and
                # would show as an unplanned one.
                continue
            starts.append(start)
            ends.append(end)
            types[reg] = _CANON_SHORT.get(atype, atype)
            icao24_by_reg[reg] = icao24

            leg = {
                "fl": f"{airline}{fnum}", "num": fnum, "fdate": fdate.isoformat(),
                "dep": dep, "arr": arr,
                "start": start.isoformat(), "end": end.isoformat(),
                "dep_t": dep_t.isoformat(), "arr_t": arr_t.isoformat() if arr_t else None,
                "dur": dur, "seed": seed, "swap": (fdate, fnum) in swapped,
                "lead": (fdate - today).days, "prev": f"{pa}{pn}" if pn else None,
                "status": "planned", "act": None,
                "seg": seg, "nseg": len(bars), "route": route,
                # how likely this tail is to fly it, in percent
                "chance": chance if tail == (reg or "").strip() else None,
                # beyond the day every fleet is read to; a look too old to trust
                "pencilled": (fdate - today).days > BOOK_HORIZON_DAYS,
                "stale": seen is not None and now_utc - seen > _LOOK_MAX_AGE and start >= now_fake,
            }
            slot["leg"] = leg
            by_reg[reg].append(leg)

    # Plan-vs-actual overlay for the legs whose planned departure is in the past.
    for reg, slots in begun.items():
        _overlay(slots, actuals.get(reg, []))
        for slot in slots:
            leg, act = slot["leg"], slot.get("act")
            if leg is None:
                continue
            if act is None:
                leg["status"] = "missing"
                continue
            leg["status"] = "tracked" if _as_planned(slot, act) else "deviation"
            leg["act"] = {
                "start": act["start"].isoformat(), "end": act["end"].isoformat(),
                "dep": act["dep"], "arr": act["arr"], "cs": act["cs"],
                "delta": (round((act["start"] - slot["start"]).total_seconds() / 60)
                          if act["dep"] else None),
            }

    # Actual legs with no matching plan (positioning, tactical, or unseeded);
    # one not seen leaving is too little to go on.
    for reg, acts in actuals.items():
        if reg not in types:
            continue
        for act in acts:
            if (act["used"] or not act["dep"] or act["start"] >= now_fake
                    or act["end"] < win_start):
                continue
            starts.append(act["start"])
            ends.append(act["end"])
            by_reg[reg].append({
                "fl": act["cs"] or "—", "num": None, "fdate": None,
                "dep": act["dep"], "arr": act["arr"] or "?",
                "start": act["start"].isoformat(), "end": act["end"].isoformat(),
                "dep_t": act["start"].isoformat(), "arr_t": act["end"].isoformat(),
                "dur": None, "seed": None, "swap": False, "lead": None, "prev": None,
                "status": "extra", "act": None,
            })

    if not starts:
        return {"airframes": [], "window": None, "now": now_fake.isoformat(),
                "generated": datetime.now(timezone.utc).isoformat()}

    # win_start is now-24h (set above); window runs through the last planned arrival.
    win_end = max(ends).replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    type_order = {"748": 0, "388": 1, "788": 2, "789": 3, "78X": 4, "359": 5, "35K": 6}
    airframes = [
        {"reg": reg, "type": types[reg],
         "icao24": icao24_by_reg.get(reg), "cabin": cabins.get((reg or "").strip()),
         "allegris": (reg or "").strip() in alleg,
         "legs": sorted(by_reg[reg], key=lambda x: x["start"])}
        for reg in by_reg
    ]
    # the visitor's own tails (browser storage) are pinned client-side
    airframes.sort(key=lambda a: (type_order.get(a["type"], 9), a["reg"]))
    # where the pencilled days begin: the midnight after day BOOK_HORIZON_DAYS
    pencil = datetime.combine(today + timedelta(days=BOOK_HORIZON_DAYS + 1), datetime.min.time(),
                              tzinfo=timezone.utc)
    return {
        "airframes": airframes,
        "window": {"start": win_start.isoformat(), "end": win_end.isoformat(),
                   "pencil": pencil.isoformat()},
        "now": now_fake.isoformat(),
        "generated": datetime.now(timezone.utc).isoformat(),
        "swaps": len(swapped),
        "days": _HORIZON_MAX_DAYS,
    }


def _view_end(airframes, days):
    """The midnight after the last leg of flight day `days` or before (the
    past and ADS-B's own legs count too); None without one."""
    ends = [datetime.fromisoformat(l["end"]) for a in airframes for l in a["legs"]
            if l["lead"] is None or l["lead"] <= days]
    return max(ends).replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1) if ends else None


def _schedule_view(data, days):
    """The Schedule to day `days` ahead: the legs further out dropped (the
    past and ADS-B's own legs stay), the window ending after the last one.
    `window.firm` is where the window of BOOK_HORIZON_DAYS ends: the page keeps
    that span at its width and scrolls to the rest."""
    if not data.get("airframes"):
        return data
    firm = _view_end(data["airframes"], BOOK_HORIZON_DAYS)
    window = dict(data["window"], firm=firm.isoformat() if firm else data["window"]["end"])
    if days >= data.get("days", days):
        return dict(data, window=window)
    afs = []
    for a in data["airframes"]:
        legs = [l for l in a["legs"] if l["lead"] is None or l["lead"] <= days]
        if legs:
            afs.append(dict(a, legs=legs))
    end = _view_end(afs, days)
    if end is None:
        return dict(data, airframes=[], days=days, window=window)
    return dict(data, airframes=afs, days=days, window=dict(window, end=end.isoformat()))


# Kept warm (warm.py), rebuilt every five minutes: the ADS-B flights behind the
# past land every half hour (flight_detector at :15 and :45), the plan with the
# collector's runs. The NOW line is the build's, so at most five minutes behind.
_SCHEDULE_DATA = warm.Payload(300, _build_schedule, _db)


@app.route("/api/schedule")
def api_schedule():
    """The Schedule page's Gantt (_build_schedule), from the kept copy: to
    BOOK_HORIZON_DAYS, or ?days=N (at most as far as any fleet is shown)."""
    try:
        days = int(request.args.get("days") or BOOK_HORIZON_DAYS)
    except ValueError:
        return jsonify({"error": "days must be a number"}), 400
    try:
        return jsonify(_schedule_view(_SCHEDULE_DATA.get(), max(0, days)))
    except Exception as e:
        return jsonify({"error": str(e)}), 503


@app.route("/api/schedule/flight/<airline>/<number>/<fdate>")
def api_schedule_flight(airline, number, fdate):
    """Detail for one planned flight: the latest snapshot's full info plus the
    assignment history (which tail was planned at each nightly snapshot), so a
    reassignment shows what was *originally* planned vs. what's planned now."""
    try:
        fdate_d = date.fromisoformat(fdate)
    except ValueError:
        return jsonify({"error": "bad date"}), 400
    airline = airline.upper()
    try:
        conn = _db()
    except Exception as e:
        return jsonify({"error": str(e)}), 503
    try:
        latest = _q(conn, """
            SELECT o.registration, a.aircraft_type, o.dep_airport_iata, o.arr_airport_iata,
                   o.dep_scheduled, o.arr_scheduled, o.overall_status,
                   o.prev_airline, o.prev_flight_number, o.prev_flight_date, o.raw, o.observed_date
            FROM flight_status_observations o
            LEFT JOIN aircraft a ON a.registration = o.registration
            WHERE o.flight_date=%s AND o.airline=%s AND o.flight_number=%s AND o.found
            ORDER BY o.observed_at DESC LIMIT 1
        """, (fdate_d, airline, number))
        hist = _q(conn, """
            SELECT o.observed_date, o.registration, a.aircraft_type, o.overall_status, o.found
            FROM flight_status_observations o
            LEFT JOIN aircraft a ON a.registration = o.registration
            WHERE o.flight_date=%s AND o.airline=%s AND o.flight_number=%s
            ORDER BY o.observed_at
        """, (fdate_d, airline, number))
        stats, _hist = _booking_model(conn)
        mleg = None
        if stats is not None:
            found = _q(conn, _leg_sql(conn) + " WHERE flight_date = %s AND airline = %s"
                                        " AND flight_number = %s", (fdate_d, airline, number))
            mleg = _leg_from_row(found[0]) if found else None
        stab = _reassignment_stability(conn) if mleg is None else None
        alleg = _allegris_tails(conn)
        subs = _tail_subtypes(conn)
    finally:
        conn.close()

    # With per-pass rows (migration 009) a day holds several snapshots; collapse
    # runs of identical assignment state so the history reads as changes (each
    # row = the pass that first saw that state), not one row per pass.
    history = []
    for (d, reg, at, st, found) in hist:
        if history and history[-1]["reg"] == reg and history[-1]["found"] == found:
            continue
        history.append({
            "observed": d.isoformat(), "reg": reg,
            "type": _CANON_SHORT.get(at, at) if at else None,
            "allegris": (reg or "").strip() in alleg,
            "status": st, "found": found,
        })
    regs_seq = [h["reg"] for h in history if h["reg"]]
    out = {
        "flight": f"{airline}{number}", "flight_date": fdate,
        "found": bool(latest), "history": history,
        "original_reg": regs_seq[0] if regs_seq else None,
        "reassigned": len(set(regs_seq)) > 1,
    }
    if latest:
        (reg, at, dep, arr, dep_t, arr_t, st, pa, pn, pd, raw, obs_d) = latest[0]
        raw = raw or {}
        _lead = (fdate_d - date.today()).days
        early = False
        if mleg is not None:
            pub = _published(mleg)
            _hold = _published_hold(stats, mleg)
            # a tail the pages do not count as published: beyond its fleet's
            # horizon, or seen too long ago — the dialog says so, as the card did
            early = bool(reg) and pub is None and (
                mleg["dep_utc"] is not None and mleg["dep_utc"] > datetime.now(timezone.utc))
        else:
            _hold = (_hold_probability(stab, _lead, f"{dep or '?'}-{arr or '?'}",
                                       _CANON_SHORT.get(at, at)) if _lead >= 0 else None)
        all_legs = raw.get("legs") or [{}]
        leg = all_legs[0]
        depj, arrj = leg.get("departure") or {}, leg.get("arrival") or {}
        legs_out = []
        if len(all_legs) > 1:
            # a flight of several legs: its end is the last leg's arrival
            arrj = all_legs[-1].get("arrival") or {}
            arr = arrj.get("arrivalAirport") or arr
            arr_t = _fis_wall(arrj.get("arrivalScheduledTime")) or arr_t
            for lg in all_legs:
                dj, aj = lg.get("departure") or {}, lg.get("arrival") or {}
                legs_out.append({
                    "dep": dj.get("departureAirport"), "arr": aj.get("arrivalAirport"),
                    "dep_sched": _iso_or_none(_fis_wall(dj.get("departureScheduledTime"))),
                    "arr_sched": _iso_or_none(_fis_wall(aj.get("arrivalScheduledTime"))),
                    "dep_gate": dj.get("departureGate"), "arr_gate": aj.get("arrivalGate"),
                    "duration": lg.get("flightDuration"), "status": lg.get("overallStatus")})
        ac = raw.get("aircraftInfo") or {}
        cs = [(m.get("marketingFlightAirlineIndicator") or "") + (m.get("marketingFlightNumber") or "")
              for m in (leg.get("marketingFlightNumbers") or [])]
        out.update({
            "current_reg": reg, "current_type": _CANON_SHORT.get(at, at) if at else None,
            "allegris": bool(ac.get("allegris")),  # this flight's payload, not the tail-set
            "seat_map": _seat_map(subs.get((reg or "").strip())) if reg else None,
            "cabin": _parse_seat_config(ac.get("seatConfig")),
            "dep_iata": dep, "arr_iata": arr,
            "dep_name": depj.get("departureAirportName"), "arr_name": arrj.get("arrivalAirportName"),
            "dep_sched": dep_t.isoformat() if dep_t else None,
            "arr_sched": arr_t.isoformat() if arr_t else None,
            "dep_term": depj.get("departureTerminal"), "dep_gate": depj.get("departureGate"),
            "arr_term": arrj.get("arrivalTerminal"), "arr_gate": arrj.get("arrivalGate"),
            "duration": leg.get("flightDuration") if not legs_out else None, "status": st,
            "legs": legs_out, "via": [l["arr"] for l in legs_out[:-1]],
            "codeshares": [c for c in cs if c],
            "prev": f"{pa}{pn}" if pn else None,
            "prev_date": pd.isoformat() if pd else None,
            "observed": obs_d.isoformat(), "early": early,
            "lead": _lead, "hold": _hold,
        })
    return jsonify(out)


_BOOK_SWAP_SQL = """
    SELECT flight_date, flight_number
    FROM flight_status_observations
    WHERE found AND registration IS NOT NULL AND flight_date >= CURRENT_DATE
    GROUP BY flight_date, flight_number
    HAVING COUNT(DISTINCT registration) > 1
"""


def _codes_param(s):
    """'fra, muc' -> ['FRA','MUC'] — unique IATA-shaped codes, capped, or None."""
    codes = []
    for c in re.split(r"[,\s]+", (s or "").strip().upper()):
        if re.fullmatch(r"[A-Z0-9]{3}", c) and c not in codes:
            codes.append(c)
    return codes[:8] or None


@app.route("/api/book")
def api_book():
    """Upcoming flights for booking — tail-first (?reg=) or route-first
    (?dep=&arr=, each a comma-separated list of alternative airports) — each
    with the current published assignment, its cabin configuration, and a
    measured hold-probability (how often that tail holds to departure)."""
    reg = (request.args.get("reg") or "").strip().upper() or None
    dep = _codes_param(request.args.get("dep"))
    arr = _codes_param(request.args.get("arr"))
    if not reg and not dep and not arr:
        return jsonify({"error": "provide ?reg= (tail) or ?dep=&arr= (route, "
                                 "comma-separated for several airports)"}), 400
    try:
        conn = _db()
    except Exception as e:
        return jsonify({"error": str(e)}), 503
    target = (request.args.get("target") or "").strip().upper() or None
    try:
        stats, _hist = _booking_model(conn)
        if reg and stats is not None and stats.tail_type.get(reg) not in (None, *_SCHEDULE_TYPES):
            return jsonify({"error": f"{reg} is not read for now: only {_SCHEDULE_FLEETS} are"}), 404
        if stats is not None:
            legs = _upcoming_legs(conn, reg=reg, dep=dep, arr=arr)
            rows = [(l["flight_date"], l["airline"], l["flight_number"], l["latest_tail"],
                     l["fleet_type"], l["dep"], l["arr"], l["dep_local"], l["arr_local"],
                     l["latest_status"]) for l in legs]
        else:
            legs = None
            rows = _latest_assignments(conn, reg=reg, dep=dep, arr=arr)
            stab = _reassignment_stability(conn)
        swapped = {(r[0], r[1]) for r in _q(conn, _BOOK_SWAP_SQL)}
        alleg = _allegris_tails(conn)
        cabins = _cabin_configs(conn)
    finally:
        conn.close()

    today = date.today()
    now = datetime.now(timezone.utc)
    flights = []
    for i, (fdate, airline, fnum, r_reg, atype, d, a, dep_t, arr_t, status) in enumerate(rows):
        short = _CANON_SHORT.get(atype, atype)
        lead = (fdate - today).days
        tview = None
        if legs is not None:
            pub = _published(legs[i])
            hold = (_hold_chip(_p_target(stats, pub, legs[i], published=pub, now=now))
                    if pub else None)
            if target:
                tview = _target_view(_p_target(stats, target, legs[i], published=pub, now=now))
        else:
            hold = _hold_probability(stab, lead, f"{d or '?'}-{a or '?'}", short)
        # the layout this flight is sold with (a route without First publishes
        # no First cabin); the tail's usual cabin until the leg layer knows it
        sold = legs[i]["seat_config"] if legs is not None else None
        flights.append({
            "flight": f"{airline}{fnum}", "number": fnum, "flight_date": fdate.isoformat(),
            "dep": d, "arr": a, "via": booking_model.stops(legs[i]) if legs is not None else [],
            "dep_sched": dep_t.isoformat() if dep_t else None,
            "arr_sched": arr_t.isoformat() if arr_t else None,
            "reg": r_reg, "type": short,
            "allegris": (r_reg or "").strip() in alleg,
            "cabin": _parse_seat_config(sold or cabins.get((r_reg or "").strip())),
            "cabin_sold": bool(sold),
            # published further out than every fleet is read to: an early plan
            "lead": lead, "pencilled": lead > BOOK_HORIZON_DAYS, "status": status,
            "reassigned": (fdate, fnum) in swapped,
            "hold": hold, "target": tview,
        })
    return jsonify({
        "mode": "tail" if reg else "route",
        "query": {"reg": reg, "dep": dep, "arr": arr, "target": target},
        "model": legs is not None,
        "flights": flights,
        "horizon": flights[-1]["flight_date"] if flights else None,
        "generated": datetime.now(timezone.utc).isoformat(),
    })


@app.route("/api/book/plan")
def api_book_plan():
    """The booking planner: for one target tail, every candidate flight in a
    date range — optionally one route (dep/arr: comma-separated IATA lists) —
    with P(target operates it), ranked. The candidates are the flights FIS
    lists, with the tail published now as far as that fleet's horizon reaches
    (`published`, or `pencilled` beyond the day every fleet is read to), and
    beyond what FIS lists the timetable projected from recent weeks and from
    what it lists (booking_model.project_schedule).
    ?target=D-ABYN [&dep=FRA&arr=EZE] [&from=YYYY-MM-DD&to=YYYY-MM-DD]"""
    target = (request.args.get("target") or "").strip().upper() or None
    if not target:
        return jsonify({"error": "provide ?target= (a registration, e.g. D-ABYN)"}), 400
    dep = _codes_param(request.args.get("dep"))
    arr = _codes_param(request.args.get("arr"))
    today = date.today()
    try:
        d_from = date.fromisoformat(request.args.get("from") or today.isoformat())
        d_to = date.fromisoformat(request.args.get("to")
                                  or (today + timedelta(days=PLAN_DEFAULT_DAYS)).isoformat())
    except ValueError:
        return jsonify({"error": "from/to must be YYYY-MM-DD"}), 400
    d_from = max(d_from, today)
    d_to = min(d_to, today + timedelta(days=PLAN_MAX_DAYS))
    if d_to < d_from:
        return jsonify({"error": "empty date range"}), 400
    try:
        conn = _db()
    except Exception as e:
        return jsonify({"error": str(e)}), 503
    try:
        stats, hist = _booking_model(conn)
        if stats is None:
            return jsonify({"error": "the planner needs the leg layer (migration 010)"}), 503
        ttype = stats.tail_type.get(target) or _q1(
            conn, "SELECT aircraft_type FROM aircraft WHERE btrim(registration) = %s "
                  "ORDER BY is_active DESC LIMIT 1", (target,))
        if not ttype:
            return jsonify({"error": f"unknown tail {target}"}), 404
        if ttype not in _SCHEDULE_TYPES:
            return jsonify({"error": f"{target} is not read for now: only {_SCHEDULE_FLEETS} are"}), 404
        alleg = _allegris_tails(conn)
        horizon = today + timedelta(days=_horizon_days(ttype, target in alleg))
        firm = today + timedelta(days=BOOK_HORIZON_DAYS)
        # every row FIS has in the range: inside its fleet's horizon a row
        # carries the published tail, beyond it it only confirms the timetable
        listed = _upcoming_legs(conn, dep=dep, arr=arr, date_from=d_from, date_to=d_to,
                                types=None)
        own = [l for l in _upcoming_legs(conn, reg=target, date_from=today, date_to=horizon,
                                         types=None) if _published(l) == target]
        cabins = _cabin_configs(conn)
        subs = _tail_subtypes(conn)
    finally:
        conn.close()

    now = datetime.now(timezone.utc)
    cands, have = [], set()
    for leg in listed:
        pub = _published(leg)
        if leg["fleet_type"] != ttype and pub != target:
            continue  # another fleet: the target flies it only as a rare substitution
        cands.append((leg, pub, "scheduled" if not pub else
                      "published" if leg["flight_date"] <= firm else "pencilled"))
        have.add((leg["flight_date"], leg["flight_number"]))
    # From the last day every fleet is read to, whatever FIS does not list is
    # projected. That day included: the 787/A350 get it from the far pass at
    # noon, and until then it would be missing from their plans every morning.
    dates = [d_from + timedelta(days=i) for i in range((d_to - d_from).days + 1)]
    for leg in booking_model.project_schedule(hist, [d for d in dates if d >= firm], now,
                                              ftype=ttype, deps=dep, arrs=arr,
                                              ahead=_model_cache["ahead"],
                                              absent=_model_cache["absent"]):
        if (leg["flight_date"], leg["flight_number"]) not in have:
            cands.append((leg, None, "projected"))

    flights = []
    for leg, pub, source in cands:
        res = _p_target(stats, target, leg, published=pub, now=now)
        if res["regime"] == "departed":
            continue
        flights.append({
            "flight": f"{leg['airline']}{leg['flight_number']}", "number": leg["flight_number"],
            "flight_date": leg["flight_date"].isoformat(), "dep": leg["dep"], "arr": leg["arr"],
            "via": booking_model.stops(leg),
            "dep_sched": leg["dep_local"].isoformat() if leg["dep_local"] else None,
            "arr_sched": leg["arr_local"].isoformat() if leg["arr_local"] else None,
            "type": _CANON_SHORT.get(leg["fleet_type"], leg["fleet_type"]),
            "source": source, "published": pub,
            # a projection across a change of timetable, with nothing of the
            # new one to go on yet: the day that timetable starts
            "timetable_change": (leg["timetable_change"].isoformat()
                                 if leg.get("timetable_change") else None),
            "published_allegris": bool(pub) and pub in alleg,
            "published_cabin": _parse_seat_config(cabins.get(pub)) if pub else None,
            # what this flight is sold with — for a projection, the layout it
            # last flew with (First is not sold on every route)
            "cabin": _parse_seat_config(leg.get("seat_config")),
            "status": leg["latest_status"] or None,
            **_target_view(res),
        })
    flights.sort(key=lambda f: (-f["p"], f["flight_date"], f["dep_sched"] or ""))

    idle = booking_model.idle_days(stats, target)
    return jsonify({
        "target": {
            "reg": target, "type": _CANON_SHORT.get(ttype, ttype), "type_code": ttype,
            "allegris": target in alleg, "cabin": _parse_seat_config(cabins.get(target)),
            "seat_map": _seat_map(subs.get(target)),
            "last_flown": stats.last_flown[target].isoformat() if target in stats.last_flown else None,
            "idle_days": round(idle, 1) if idle is not None else None,
            "fit": stats.fit.get(ttype),
            "published_legs": [{"flight": f"{l['airline']}{l['flight_number']}",
                                "flight_date": l["flight_date"].isoformat(),
                                "dep": l["dep"], "arr": l["arr"],
                                "dep_sched": l["dep_local"].isoformat() if l["dep_local"] else None}
                               for l in own],
        },
        "query": {"dep": dep, "arr": arr, "from": d_from.isoformat(), "to": d_to.isoformat()},
        # tails are shown to `horizon` for this fleet; past `firm` they are pencilled
        "horizon": horizon.isoformat(), "firm": firm.isoformat(),
        "flights": flights,
        "generated": now.isoformat(),
    })


# ── Airframe profile (/airframe/<reg>) ─────────────────────────────────
# One page per tail with everything the booking decision wants about the
# airframe itself: cabin and hard product (all from the FIS payload — seat
# layout, Allegris, Wi-Fi, IFE, USB power, sub-fleet code, special livery),
# which cabin variant of its fleet it is, its cabin history, whether it's in
# service (operated legs + the last ADS-B position), where it flies and what
# it's published on next.
_REG_RE = re.compile(r"^[A-Z0-9]{1,2}-?[A-Z0-9]{2,5}$")
_serial_cache = {"has": None}


def _aircraft_has_serial(conn):
    """Whether migration 011 (aircraft.serial_number) is applied; cached once true."""
    if not _serial_cache["has"]:
        _serial_cache["has"] = bool(_q1(conn, """
            SELECT 1 FROM information_schema.columns
            WHERE table_name = 'aircraft' AND column_name = 'serial_number'"""))
    return _serial_cache["has"]


def _adsb_last_seen(conn, icao24):
    """The tail's latest ADS-B position (positions are kept 30 days) and, when
    it's on the ground, the airport it's at (nearest within 10 km)."""
    rows = _q(conn, """
        SELECT captured_at, latitude, longitude, on_ground, altitude_m, velocity_ms,
               btrim(callsign)
        FROM positions WHERE icao24 = %s ORDER BY captured_at DESC LIMIT 1
    """, (icao24,))
    if not rows:
        return None
    at, lat, lon, ground, alt, vel, cs = rows[0]
    # same ground fallback as the detector: OpenSky's on_ground flag is unreliable
    parked = bool(ground) or (alt is not None and alt < 300 and (vel or 0) < 30)
    near = None
    if parked and lat is not None and lon is not None:
        r = _q(conn, """
            SELECT icao_code,
                   earth_distance(ll_to_earth(latitude, longitude), ll_to_earth(%s, %s)) / 1000.0
            FROM airports
            ORDER BY earth_distance(ll_to_earth(latitude, longitude), ll_to_earth(%s, %s))
            LIMIT 1
        """, (lat, lon, lat, lon))
        if r and r[0][1] is not None and r[0][1] < 10:
            near = r[0][0].strip()
    return {"at": at.isoformat(), "on_ground": parked, "callsign": cs or None,
            "airport_icao": near, "airport": _icao_to_iata(near) if near else None}


def _adsb_last_flew(conn, icao24):
    """The end of the tail's latest flight in the ADS-B log, ferry flights
    included; None without one. What a parked aircraft's transponder leaves
    there has no callsign, no airport at either end, or lasts a few minutes."""
    return _q1(conn, """
        SELECT last_seen FROM flights
        WHERE icao24 = %s AND duration_minutes >= 20
          AND NULLIF(btrim(callsign), '') IS NOT NULL
          AND (NULLIF(btrim(departure_airport_icao), 'UNKN') IS NOT NULL
               OR NULLIF(btrim(arrival_airport_icao), 'UNKN') IS NOT NULL)
        ORDER BY first_seen DESC LIMIT 1
    """, (icao24,))


@app.route("/api/airframe/<reg>")
def api_airframe(reg):
    reg = reg.strip().upper()
    if not _REG_RE.match(reg):
        return jsonify({"error": "not a registration"}), 400
    try:
        conn = _db()
    except Exception as e:
        return jsonify({"error": str(e)}), 503
    try:
        stats, hist = _booking_model(conn)
        if stats is None:
            return jsonify({"error": "airframe pages need the leg layer (migration 010)"}), 503
        serial_col = ", serial_number" if _aircraft_has_serial(conn) else ", NULL"
        ac = _q(conn, f"""
            SELECT icao24, aircraft_type, aircraft_subtype, is_active, first_seen_date{serial_col}
            FROM aircraft WHERE btrim(registration) = %s
            ORDER BY is_active DESC, last_seen_date DESC NULLS LAST LIMIT 1
        """, (reg,))
        info = _q(conn, """
            SELECT raw->'aircraftInfo', observed_at FROM flight_status_observations
            WHERE found AND registration = %s AND raw IS NOT NULL
            ORDER BY observed_at DESC LIMIT 1
        """, (reg,))
        if not ac and not info:
            return jsonify({"error": f"unknown tail {reg}"}), 404
        spans = _q(conn, """
            SELECT seat_config, allegris, sub_type, first_seen, last_seen
            FROM airframe_cabin WHERE registration = %s
        """, (reg,))
        # every tail's current cabin (a glitch span only if it has nothing else)
        latest = _q(conn, """
            SELECT DISTINCT ON (registration) registration, seat_config, allegris, sub_type
            FROM airframe_cabin WHERE last_seen > NOW() - INTERVAL '45 days'
            ORDER BY registration, (last_seen - first_seen >= INTERVAL '6 hours') DESC,
                     last_seen DESC
        """)
        upcoming = _upcoming_legs(conn, reg=reg, types=None)
        seen = _adsb_last_seen(conn, ac[0][0].strip()) if ac else None
        flew = _adsb_last_flew(conn, ac[0][0].strip()) if ac else None
        cabins = _cabin_configs(conn)
        subs = _tail_subtypes(conn)
        alleg = _allegris_tails(conn)
    finally:
        conn.close()

    ftype = stats.tail_type.get(reg) or (ac[0][1] if ac else None)
    ai = (info[0][0] or {}) if info else {}
    now = datetime.now(timezone.utc)
    # physical cabin = the layout the tail is most often published with; the
    # sub-fleet code from its latest real cabin span
    physical = cabins.get(reg) or ai.get("seatConfig")
    variants = leg_stats.cabin_variants(
        {r[0]: (stats.tail_type.get(r[0]), cabins.get(r[0]) or r[1], r[0] in alleg, r[3])
         for r in latest}, ftype)
    mine = next((v for v in variants if reg in v["tails"]), None)
    tail_first = {r: bool((_parse_seat_config(c) or {}).get("F")) for r, c in cabins.items()}
    recent_cut = now - timedelta(weeks=booking_model.HISTORY_WEEKS)
    window = [l for l in hist if l["dep_utc"] and l["dep_utc"] >= recent_cut]
    flown = [l for l in leg_stats.flown(hist) if l["truth_tail"] == reg]

    nxt = []
    for leg in upcoming:
        pub = _published(leg)
        if pub != reg:
            continue
        res = _p_target(stats, reg, leg, published=pub, now=now)
        nxt.append({"flight": f"{leg['airline']}{leg['flight_number']}",
                    "number": leg["flight_number"], "flight_date": leg["flight_date"].isoformat(),
                    "dep": leg["dep"], "arr": leg["arr"], "via": booking_model.stops(leg),
                    "dep_sched": leg["dep_local"].isoformat() if leg["dep_local"] else None,
                    "hold": _hold_chip(res)})
    # When it last flew. The leg layer knows only the fleets that are read
    # (_SCHEDULE_TYPES) and their scheduled flights; ADS-B follows every tail.
    known = [t for t in (stats.last_flown.get(reg), flew,
                         datetime.fromisoformat(seen["at"]) if seen and not seen["on_ground"] else None)
             if t]
    last = max(known) if known else None
    return jsonify({
        "reg": reg,
        "type": _CANON_SHORT.get(ftype, ftype), "type_code": ftype,
        "fis_type": ai.get("aircraftType"),
        "sub_type": subs.get(reg) or ai.get("aircraftSubType"),
        "seat_map": _seat_map(subs.get(reg) or ai.get("aircraftSubType")),
        "model": ac[0][2] if ac else None, "serial": ac[0][5] if ac else None,
        "icao24": ac[0][0].strip() if ac else None,
        "active": bool(ac[0][3]) if ac else None,
        "cabin": _parse_seat_config(physical), "seat_config": physical,
        "allegris": reg in alleg or bool(ai.get("allegris")),
        # routes where this fleet flew without First on sale (last weeks)
        "first_not_sold": (leg_stats.first_not_sold(window, ftype, tail_first)
                           if tail_first.get(reg) else []),
        "amenities": {"wifi": ai.get("wifiOnBoard"), "wifi_type": ai.get("wifiType"),
                      "ife": ai.get("inFlightEntertainment"), "usb_power": ai.get("usbPower"),
                      "livery": ai.get("specialLivery") or None},
        "amenities_seen": info[0][1].isoformat() if info else None,
        "variant": mine, "variants": len(variants),
        "cabin_history": leg_stats.cabin_spans(spans),
        "status": {"last_flown": last.isoformat() if last else None,
                   "idle_days": round((now - last).total_seconds() / 86400.0, 1) if last else None,
                   "adsb": seen},
        "routes": leg_stats.route_shares(window, reg),
        "window_weeks": booking_model.HISTORY_WEEKS,
        "upcoming": nxt,
        "photo": _airframe_photo(reg, ftype),
        "recent": [{"flight": f"{l['airline']}{l['flight_number']}", "number": l["flight_number"],
                    "flight_date": l["flight_date"].isoformat(), "dep": l["dep"], "arr": l["arr"],
                    "via": booking_model.stops(l)}
                   for l in reversed(flown[-12:])],
        "generated": now.isoformat(),
    })


# Photos. Wikimedia Commons first (photos.py): its photos are freely
# licensed, so this server keeps a 1280 px copy of one per tail and serves it
# itself -- sharp on a 2x screen, shown without a click, and the visitor's
# browser never contacts Wikimedia. A background walk covers the active fleet
# and looks at each tail again weekly; an airframe page of a tail it has not
# reached yet puts that tail first. The copies live in the `photos` volume.
_PHOTOS = photos.Store(os.environ.get("PHOTO_DIR", "/var/lib/lhlogging/photos"))


def _photo_tails():
    conn = _db()
    try:
        return [(r[0], r[1]) for r in _q(conn, """
            SELECT btrim(registration), aircraft_type FROM aircraft
            WHERE is_active AND btrim(registration) ~ '^[A-Z0-9]{1,2}-[A-Z0-9]{2,5}$'
            ORDER BY last_seen_date DESC NULLS LAST""")]
    finally:
        conn.close()


_PHOTO_KEEPER = photos.Keeper(_PHOTOS, _photo_tails)


def _airframe_photo(reg, ftype):
    """The kept photo's URL and credit for the airframe payload, or None."""
    try:
        ph = _PHOTOS.public(reg)
        if ph is None and _PHOTOS.meta(reg) is None:
            _PHOTO_KEEPER.want(reg, ftype)
        return ph
    except Exception:
        return None


@app.route("/photos/<reg>.jpg")
def airframe_photo_file(reg):
    f = _PHOTOS.image(reg) if _REG_RE.match(reg) else None
    if f is None:
        abort(404)
    return send_from_directory(f.parent, f.name, max_age=86400)


# A tail without a usable Commons photo falls back to Planespotters. Their
# terms allow hotlinking a thumbnail (with credit and a link back) but not
# copying it, and our privacy page promises no third-party requests without
# the visitor's action. So that photo is click-to-load: the click asks this
# endpoint, which looks up the thumbnail *metadata* server-side (no visitor
# data leaves; kept an hour), and only then does the visitor's browser load
# the image from Planespotters.
_PLANESPOTTERS_API = "https://api.planespotters.net/pub/photos/reg/%s"
_PLANESPOTTERS_TTL_S = 3600
_planespotters_cache = {}


@app.route("/api/airframe/<reg>/planespotters")
def api_airframe_planespotters(reg):
    reg = reg.strip().upper()
    if not _REG_RE.match(reg):
        return jsonify({"error": "not a registration"}), 400
    hit = _planespotters_cache.get(reg)
    if hit and time.time() - hit[0] < _PLANESPOTTERS_TTL_S:
        return jsonify(hit[1])
    try:
        req = urllib.request.Request(_PLANESPOTTERS_API % reg, headers={"User-Agent": photos.UA})
        with urllib.request.urlopen(req, timeout=8) as resp:
            found = json.load(resp).get("photos") or []
    except Exception:
        return jsonify({"error": "Planespotters did not answer"}), 502
    out = {"photo": None}
    if found:
        p = found[0]
        thumb = p.get("thumbnail_large") or p.get("thumbnail") or {}
        if thumb.get("src") and p.get("link"):
            out = {"photo": {"src": thumb["src"], "size": thumb.get("size"),
                             "link": p["link"], "photographer": p.get("photographer")}}
    _planespotters_cache[reg] = (time.time(), out)
    return jsonify(out)


# Airport pickers on /book suggest from this: every dep/arr airport seen in
# recent FIS payloads, with the city name FIS itself publishes (ICN → "Seoul").
# Derived at read time from raw, so the list tracks the collected network
# exactly — no airports-table change, no migration. `n` (observation count)
# lets the client rank busier airports first. Kept warm (warm.py) and rebuilt
# once a day: it reads 120 days of raw payloads (2.9 s), and the network
# barely moves.
def _build_book_airports(conn):
    rows = _q(conn, """
        WITH ends AS (
            SELECT raw->'legs'->0->'departure'->>'departureAirport' AS code,
                   raw->'legs'->0->'departure'->>'departureAirportName' AS name
            FROM flight_status_observations
            WHERE found AND raw IS NOT NULL
              AND observed_at >= NOW() - INTERVAL '120 days'
            UNION ALL
            SELECT raw->'legs'->0->'arrival'->>'arrivalAirport',
                   raw->'legs'->0->'arrival'->>'arrivalAirportName'
            FROM flight_status_observations
            WHERE found AND raw IS NOT NULL
              AND observed_at >= NOW() - INTERVAL '120 days'
        )
        SELECT code, name, n FROM (
            SELECT code, name,
                   SUM(COUNT(*)) OVER (PARTITION BY code) AS n,
                   ROW_NUMBER() OVER (PARTITION BY code
                                      ORDER BY COUNT(*) DESC) AS rk
            FROM ends WHERE code IS NOT NULL
            GROUP BY code, name
        ) t WHERE rk = 1 ORDER BY code
    """)
    return [{"code": c, "name": nm, "n": int(n)} for c, nm, n in rows]


_BOOK_AIRPORTS = warm.Payload(86400, _build_book_airports, _db)


def _book_airports(conn):
    try:
        return _BOOK_AIRPORTS.get(conn)
    except Exception:
        return []  # no suggestions beats a 500 mid-request


@app.route("/api/book/airports")
def api_book_airports():
    """Searchable airports for the /book route pickers (see _book_airports)."""
    try:
        data = _BOOK_AIRPORTS.get()
    except Exception as e:
        return jsonify({"error": str(e)}), 503
    return jsonify({"airports": data,
                    "generated": datetime.fromtimestamp(_BOOK_AIRPORTS.ts, timezone.utc).isoformat()})


# ── Map mode on /book ─────────────────────────────────────────────────────
# Land + country outlines, Natural Earth 1:110m "admin_0_countries" (public
# domain), Douglas-Peucker simplified to ~0.35deg and rounded to 2dp — enough
# to recognise a coastline, small enough to inline. Antarctica is dropped and
# the far south clipped at -58deg: no scheduled service down there, and the
# equirectangular smear would only waste canvas.
#
# Coordinates ARE the SVG user space: the page draws with an equirectangular
# projection, so x = longitude and y = -latitude, no client-side maths.
# Regenerate both this and _AIRPORT_LL with tools/build_book_map.py if the
# outline ever needs more detail or the network reaches a new field.
_WORLD_OUTLINE = (
    "M33.9,0.95L37.7,3.1L37.77,3.68L39.2,4.68L38.74,5.91L39.44,6.84L39.19,8.49L40.32,10.32L39.52,"
    "10.9L36.51,11.72L34.56,11.52L33.74,9.42L30.74,8.34L29.62,6.52L29.34,4.5L30.75,3.36L30.42,1.1"
    "3L33.9,0.95ZM-8.67,-27.66L-8.69,-25.88L-11.97,-25.93L-11.94,-23.37L-12.87,-23.28L-12.93,-21."
    "33L-17.06,-21L-17.02,-21.42L-14.75,-21.5L-13.89,-23.69L-12.5,-24.77L-11.39,-26.88L-8.79,-27."
    "12L-8.67,-27.66ZM-122.84,-49L-127.44,-50.83L-127.85,-52.33L-129.13,-52.76L-129.31,-53.56L-13"
    "0.51,-54.29L-130.01,-55.92L-131.71,-56.55L-135.48,-59.79L-137.45,-58.91L-139.04,-60L-141,-60"
    ".31L-140.99,-69.71L-136.5,-68.9L-129.79,-70.19L-129.11,-69.78L-128.14,-70.48L-125.76,-69.48L"
    "-124.42,-70.16L-124.29,-69.4L-121.47,-69.8L-115.25,-68.91L-113.9,-68.4L-115.3,-67.9L-113.5,-"
    "67.69L-109.95,-67.98L-108.88,-67.38L-107.79,-67.89L-108.81,-68.31L-108.17,-68.65L-106.15,-68"
    ".8L-101.45,-67.65L-98.44,-67.78L-98.56,-68.4L-97.67,-68.58L-96.12,-68.24L-96.13,-67.29L-95.4"
    "9,-68.09L-94.69,-68.06L-94.23,-69.07L-96.47,-70.09L-96.39,-71.19L-95.21,-71.92L-92.88,-71.32"
    "L-91.52,-70.19L-92.41,-69.7L-90.55,-69.5L-90.55,-68.47L-89.22,-69.26L-88.02,-68.62L-88.32,-6"
    "7.87L-87.35,-67.2L-85.58,-68.78L-85.52,-69.88L-82.62,-69.66L-81.28,-69.16L-81.96,-68.13L-81."
    "26,-67.6L-81.39,-67.11L-83.34,-66.41L-85.77,-66.56L-87.32,-64.78L-90.7,-63.61L-90.77,-62.96L"
    "-91.93,-62.84L-94.24,-60.9L-94.68,-58.95L-93.22,-58.78L-92.3,-57.09L-90.9,-57.28L-85.01,-55."
    "3L-82.27,-55.15L-82.13,-53.28L-79.91,-51.21L-78.6,-52.56L-79.83,-54.67L-78.23,-55.14L-76.54,"
    "-56.53L-77.3,-58.05L-78.52,-58.8L-77.34,-59.85L-78.11,-62.32L-73.84,-62.44L-71.37,-61.14L-69"
    ".59,-61.06L-69.29,-58.96L-67.65,-58.21L-66.2,-58.77L-64.58,-60.34L-61.4,-56.97L-61.8,-56.34L"
    "-57.33,-54.63L-56.94,-53.78L-55.76,-53.27L-55.68,-52.15L-60.03,-50.24L-66.4,-50.23L-71.1,-46"
    ".82L-68.65,-48.3L-65.06,-49.23L-64.17,-48.74L-65.12,-48.07L-64.47,-46.24L-61.52,-45.88L-60.5"
    "2,-47.01L-59.8,-45.92L-65.36,-43.55L-66.12,-43.62L-66.16,-44.47L-64.43,-45.29L-67.14,-45.14L"
    "-67.79,-45.7L-67.79,-47.07L-69.24,-47.45L-71.51,-45.01L-74.87,-45L-76.82,-43.63L-78.72,-43.6"
    "3L-79.17,-43.47L-78.94,-42.86L-82.44,-41.68L-83.14,-41.98L-82.14,-43.57L-82.55,-45.35L-88.38"
    ",-48.3L-91.64,-48.14L-94.33,-48.67L-94.82,-49.39L-95.16,-49L-122.84,-49ZM-79.78,-72.8L-80.83"
    ",-73.69L-78.06,-73.65L-76.25,-72.83L-79.78,-72.8ZM-93.61,-74.98L-94.16,-74.59L-96.82,-74.93L"
    "-94.85,-75.65L-93.61,-74.98ZM-96.75,-78.77L-95.56,-78.42L-97.31,-77.85L-98.63,-78.87L-96.75,"
    "-78.77ZM-88.15,-74.39L-92.42,-74.84L-92.89,-75.88L-93.89,-76.32L-97.12,-76.75L-96.75,-77.16L"
    "-91.61,-76.78L-90.74,-76.45L-90.97,-76.07L-89.19,-75.61L-81.13,-75.71L-79.83,-74.92L-88.15,-"
    "74.39ZM-111.26,-78.15L-109.85,-78L-112.05,-77.41L-113.53,-77.73L-111.26,-78.15ZM-55.6,-51.32"
    "L-56.8,-49.81L-56.14,-50.15L-55.47,-49.94L-55.82,-49.59L-53.48,-49.25L-53.79,-48.52L-53.09,-"
    "48.69L-52.65,-47.54L-53.07,-46.66L-54.18,-46.81L-54.24,-47.75L-55.4,-46.88L-56,-46.92L-55.29"
    ",-47.39L-56.25,-47.63L-59.27,-47.6L-58.8,-48.25L-59.23,-48.52L-57.36,-50.72L-55.87,-51.63L-5"
    "5.6,-51.32ZM-83.88,-65.11L-80.1,-63.73L-80.99,-63.41L-83.11,-64.1L-85.52,-63.05L-85.87,-63.6"
    "4L-87.22,-63.54L-86.35,-64.04L-85.88,-65.74L-83.88,-65.11ZM-78.77,-72.35L-77.82,-72.75L-74.2"
    "3,-71.77L-74.1,-71.33L-72.24,-71.56L-68.79,-70.53L-66.97,-69.19L-68.81,-68.72L-61.85,-66.86L"
    "-63.92,-65L-66.72,-66.39L-68.02,-66.26L-68.14,-65.69L-65.32,-64.38L-64.67,-63.39L-65.01,-62."
    "67L-68.78,-63.75L-66.17,-61.93L-68.88,-62.33L-74.83,-64.68L-77.71,-64.23L-78.56,-64.57L-77.9"
    ",-65.31L-73.96,-65.45L-73.94,-66.31L-72.65,-67.28L-73.31,-68.07L-76.87,-68.89L-76.23,-69.15L"
    "-78.96,-70.17L-81.31,-69.74L-88.68,-70.41L-89.51,-70.76L-88.47,-71.22L-89.89,-71.22L-90.21,-"
    "72.24L-88.41,-73.54L-85.83,-73.8L-86.56,-73.16L-85.77,-72.53L-84.85,-73.34L-82.32,-73.75L-80"
    ".6,-72.72L-80.75,-72.06L-78.77,-72.35ZM-94.5,-74.13L-90.51,-73.86L-94.27,-72.02L-95.41,-72.0"
    "6L-96.02,-73.44L-94.5,-74.13ZM-122.85,-76.12L-119.1,-77.51L-116.2,-77.65L-116.34,-76.88L-117"
    ".11,-76.53L-122.85,-76.12ZM-132.71,-54.04L-131.75,-54.12L-132.05,-52.98L-131.18,-52.18L-133."
    "05,-53.41L-133.18,-54.17L-132.71,-54.04ZM-105.49,-79.3L-100.83,-78.8L-99.67,-77.91L-105.18,-"
    "78.38L-104.21,-78.68L-105.49,-79.3ZM-123.51,-48.51L-125.66,-48.83L-128.06,-49.99L-128.36,-50"
    ".77L-125.76,-50.3L-123.51,-48.51ZM-121.54,-74.45L-117.56,-74.19L-115.51,-73.48L-119.22,-72.5"
    "2L-120.46,-71.38L-123.09,-70.9L-125.93,-71.87L-123.94,-73.68L-124.92,-74.29L-121.54,-74.45ZM"
    "-107.82,-75.85L-105.88,-75.97L-105.7,-75.48L-106.31,-75.01L-112.22,-74.42L-113.87,-74.72L-11"
    "1.79,-75.16L-117.71,-75.22L-115.4,-76.48L-109.07,-75.47L-110.5,-76.43L-109.58,-76.79L-108.55"
    ",-76.68L-107.82,-75.85ZM-106.52,-73.08L-105.4,-72.67L-104.46,-70.99L-100.98,-70.02L-101.09,-"
    "69.58L-102.73,-69.5L-102.09,-69.12L-102.43,-68.75L-105.96,-69.18L-113.31,-68.54L-117.34,-69."
    "96L-112.42,-70.37L-117.9,-70.54L-118.43,-70.91L-116.11,-71.31L-119.4,-71.56L-117.87,-72.71L-"
    "115.19,-73.31L-114.17,-73.12L-114.67,-72.65L-112.44,-72.96L-111.05,-72.45L-109.92,-72.96L-10"
    "8.19,-71.65L-107.69,-72.07L-108.4,-73.09L-106.52,-73.08ZM-100.44,-72.71L-101.54,-73.36L-100."
    "36,-73.84L-97.38,-73.76L-97.12,-73.47L-98.05,-72.99L-96.54,-72.56L-96.72,-71.66L-98.36,-71.2"
    "7L-102.5,-72.51L-100.44,-72.71ZM-98.5,-76.72L-97.74,-76.26L-98.16,-75L-102.5,-75.56L-102.57,"
    "-76.34L-98.5,-76.72ZM-96.02,-80.6L-94.3,-80.98L-94.74,-81.21L-92.41,-81.26L-87.81,-80.32L-85"
    ".81,-79.34L-89.04,-78.29L-92.88,-78.34L-93.95,-78.75L-93.15,-79.38L-94.97,-79.37L-96.71,-80."
    "16L-96.02,-80.6ZM-91.59,-81.89L-85.5,-82.65L-83.18,-82.32L-82.42,-82.86L-79.31,-83.13L-61.85"
    ",-82.63L-67.66,-81.5L-65.48,-81.51L-71.18,-79.8L-76.91,-79.32L-75.53,-79.2L-76.22,-79.02L-75"
    ".39,-78.53L-79.76,-77.21L-77.89,-76.78L-80.56,-76.18L-89.49,-76.47L-89.62,-76.95L-87.77,-77."
    "18L-88.26,-77.9L-84.98,-77.54L-87.96,-78.37L-85.09,-79.35L-86.93,-80.25L-81.85,-80.46L-87.6,"
    "-80.52L-91.59,-81.89ZM-75.22,-67.44L-76.99,-67.1L-77.24,-67.59L-75.9,-68.29L-75.11,-68.01L-7"
    "5.22,-67.44ZM-96.26,-69.49L-95.65,-69.11L-96.27,-68.76L-99.8,-69.4L-98.22,-70.14L-96.26,-69."
    "49ZM-122.84,-49L-95.16,-49L-94.82,-49.39L-94.33,-48.67L-91.64,-48.14L-88.38,-48.3L-82.55,-45"
    ".35L-82.14,-43.57L-83.12,-42.08L-82.69,-41.68L-78.94,-42.86L-79.17,-43.47L-78.72,-43.63L-76."
    "82,-43.63L-74.87,-45L-71.51,-45.01L-69.24,-47.45L-67.79,-47.07L-67.79,-45.7L-66.96,-44.81L-7"
    "0.12,-43.68L-70.83,-42.34L-69.97,-41.64L-73.71,-40.93L-71.94,-40.93L-73.95,-40.75L-74.91,-38"
    ".94L-75.53,-39.5L-75.06,-38.4L-75.94,-37.22L-75.72,-37.94L-76.35,-39.15L-76.33,-38.08L-76.99"
    ",-38.24L-76.3,-37.92L-75.73,-35.55L-81.34,-31.44L-81.31,-30.04L-80.06,-26.88L-80.38,-25.21L-"
    "81.17,-25.2L-81.71,-25.87L-83.71,-29.94L-85.11,-29.64L-86.4,-30.4L-89.59,-30.16L-89.41,-29.1"
    "6L-93.23,-29.78L-94.69,-29.48L-97.14,-27.83L-97.14,-25.87L-97.53,-25.84L-99.02,-26.37L-100.9"
    "6,-29.38L-102.48,-29.76L-103.11,-28.97L-103.94,-29.27L-106.51,-31.75L-111.02,-31.33L-114.72,"
    "-32.72L-117.13,-32.54L-118.52,-34.03L-120.62,-34.61L-124.4,-40.31L-124.53,-42.77L-123.9,-45."
    "52L-124.69,-48.18L-123.12,-48.04L-122.59,-47.1L-122.84,-49ZM-153.23,-57.97L-152.14,-57.59L-1"
    "54.01,-56.73L-154.52,-56.99L-154.67,-57.46L-153.23,-57.97ZM-140.99,-69.71L-141,-60.31L-139.0"
    "4,-60L-137.45,-58.91L-135.48,-59.79L-131.71,-56.55L-130.01,-55.92L-130.54,-54.8L-131.97,-55."
    "5L-134.08,-58.12L-136.63,-58.21L-139.87,-59.54L-147.11,-60.88L-148.22,-60.67L-148.02,-59.98L"
    "-151.72,-59.16L-151.41,-60.73L-150.35,-61.03L-150.62,-61.28L-154.02,-59.35L-153.29,-58.86L-1"
    "54.23,-58.15L-158.43,-55.99L-164.94,-54.57L-158.68,-57.02L-157.72,-57.57L-157.04,-58.92L-159"
    ".06,-58.42L-160.36,-59.07L-161.97,-58.67L-161.87,-59.63L-162.52,-59.99L-163.82,-59.8L-165.35"
    ",-60.51L-166.12,-61.5L-165.73,-62.07L-164.56,-63.15L-160.77,-63.77L-161.52,-64.4L-160.78,-64"
    ".79L-164.96,-64.45L-168.11,-65.67L-164.47,-66.58L-163.65,-66.58L-163.79,-66.08L-161.68,-66.1"
    "2L-166.76,-68.36L-166.2,-68.88L-164.43,-68.92L-161.91,-70.33L-156.58,-71.36L-154.34,-70.7L-1"
    "40.99,-69.71ZM87.36,-49.21L85.77,-48.46L85.16,-47L83.18,-47.33L82.46,-45.54L79.97,-44.92L80."
    "87,-43.18L80.18,-42.92L80.26,-42.35L74.21,-43.3L73.49,-42.5L71.19,-42.7L68.63,-40.67L66.71,-"
    "41.17L66.51,-41.99L66.02,-41.99L66.1,-43L64.9,-43.73L62.01,-43.5L58.5,-45.59L55.93,-45L55.97"
    ",-41.31L54.08,-42.32L52.5,-41.78L52.5,-42.79L51.34,-43.13L50.31,-44.61L51.28,-44.51L51.32,-4"
    "5.25L53.04,-45.26L53.04,-46.85L51.19,-47.05L49.1,-46.4L48.06,-47.74L46.47,-48.39L47.55,-50.4"
    "5L48.58,-49.87L48.7,-50.61L50.77,-51.69L52.33,-51.72L55.72,-50.62L56.78,-51.04L61.34,-50.8L6"
    "1.59,-51.27L59.97,-51.96L61.7,-52.98L60.98,-53.66L61.44,-54.01L69.07,-55.39L70.87,-55.17L71."
    "18,-54.13L73.51,-54.04L73.43,-53.49L76.89,-54.49L76.53,-54.18L80.04,-50.86L80.57,-51.39L81.9"
    "5,-50.81L83.38,-51.07L87.36,-49.21ZM55.97,-41.31L55.93,-45L58.5,-45.59L62.01,-43.5L64.9,-43."
    "73L66.1,-43L66.02,-41.99L66.51,-41.99L66.71,-41.17L67.99,-41.14L68.26,-40.66L70.96,-42.27L70"
    ".42,-41.52L73.06,-40.87L71.77,-40.15L70.6,-40.22L70.67,-40.96L69.33,-40.73L68.54,-39.53L67.7"
    ",-39.58L67.44,-39.14L68.18,-38.9L68.39,-38.16L67.83,-37.14L66.52,-37.36L66.55,-37.97L64.17,-"
    "38.89L62.37,-40.05L61.88,-41.08L60.47,-41.22L59.98,-42.22L58.63,-42.75L56.93,-41.83L57.1,-41"
    ".32L55.97,-41.31ZM141,2.6L144.58,3.86L145.98,5.47L147.65,6.08L147.89,6.61L146.97,6.72L147.19"
    ",7.39L150.69,10.58L147.91,10.13L146.05,8.07L144.74,7.63L143.29,8.25L143.41,8.98L142.63,9.33L"
    "141.03,9.12L141,2.6ZM151.3,5.84L149.71,6.32L148.32,5.75L149.85,5.51L150.14,5L150.24,5.53L150"
    ".81,5.46L151.65,4.76L151.54,4.17L152.14,4.15L152.32,4.87L151.3,5.84ZM141,2.6L141.03,9.12L140"
    ".14,8.3L137.61,8.41L138.67,7.32L137.93,5.39L133.66,3.54L132.98,4.11L131.99,2.82L133.7,2.21L1"
    "32.23,2.21L130.52,0.94L132.38,0.37L133.99,0.78L134.42,2.77L135.46,3.37L137.44,1.7L141,2.6ZM1"
    "24.97,8.89L124.44,10.14L123.46,10.24L123.98,9.29L124.97,8.89ZM117.88,-4.14L117.31,-3.23L117."
    "88,-1.83L119,-0.9L117.81,-0.78L117.52,0.8L116.56,1.49L116.15,4.01L116,3.66L114.86,4.11L113.2"
    "6,3.12L112.07,3.48L111.7,2.99L110.22,2.93L108.95,-0.42L109.66,-2.01L110.51,-0.77L112.86,-1.5"
    "L113.81,-1.22L114.62,-1.43L115.87,-4.31L117.88,-4.14ZM129.37,2.8L130.47,3.09L130.83,3.86L127"
    ".9,3.39L128.14,2.84L129.37,2.8ZM127.93,-2.17L128.69,-1.13L128.1,0.9L127.4,-1.01L127.93,-2.17"
    "ZM122.93,-0.88L125.24,-1.42L123.69,-0.24L120.18,-0.24L120.04,0.52L120.94,1.41L123.34,0.62L12"
    "1.51,1.9L123.16,5.34L122.24,5.28L122.72,4.46L121.49,4.57L120.97,2.63L120.31,2.93L120.43,5.53"
    "L119.8,5.67L119.37,5.38L119.5,3.49L118.77,2.8L119.83,-0.15L120.89,-1.31L122.93,-0.88ZM121.34"
    ",8.54L122.9,8.09L122.76,8.65L119.92,8.81L120.72,8.24L121.34,8.54ZM108.49,6.42L112.61,6.95L11"
    "2.98,7.59L115.71,8.37L114.56,8.75L105.37,6.85L106.05,5.9L108.49,6.42ZM104.37,1.08L104.89,2.3"
    "4L106.11,3.06L105.82,5.85L104.71,5.87L102.58,4.22L98.6,-1.82L95.29,-5.48L97.48,-5.25L100.64,"
    "-2.1L102.5,-1.4L103.84,-0.1L103.44,0.71L104.37,1.08ZM-68.63,52.64L-67.75,53.85L-65.05,54.7L-"
    "66.45,55.25L-68.63,54.87L-68.63,52.64ZM-57.63,30.22L-58.5,34.43L-57.23,35.29L-56.79,36.9L-57"
    ".75,38.18L-59.23,38.72L-62.34,38.83L-62.15,40.68L-62.75,41.03L-65.12,41.06L-64.98,42.06L-63."
    "76,42.04L-63.46,42.56L-65.18,43.5L-65.57,45.04L-67.29,45.55L-67.58,46.3L-65.64,47.24L-65.99,"
    "48.13L-69.14,50.73L-68.15,52.35L-71.91,52.01L-72.31,50.68L-73.33,50.38L-73.42,49.32L-72.33,4"
    "8.24L-71.66,44.97L-71.22,44.78L-72.15,42.25L-71.41,38.92L-70.81,38.55L-71.12,36.66L-70.36,36"
    ".01L-69.82,34.19L-70.54,31.37L-69.66,28.46L-68.3,26.9L-68.42,24.52L-67.33,24.03L-67.11,22.74"
    "L-66.27,21.83L-64.96,22.08L-64.38,22.8L-63.99,21.99L-62.85,22.03L-60.85,23.88L-57.78,25.16L-"
    "58.62,27.12L-55.7,27.39L-54.13,25.55L-53.65,26.92L-57.63,30.22ZM-68.63,52.64L-68.63,54.87L-6"
    "6.96,54.9L-68.15,55.61L-71.01,55.05L-74.66,52.84L-71.11,54.07L-70.27,52.93L-68.63,52.64ZM-69"
    ".59,17.58L-68.44,19.41L-68.76,20.37L-67.83,22.87L-66.99,22.99L-67.33,24.03L-68.42,24.52L-68."
    "3,26.9L-69.66,28.46L-70.54,31.37L-69.82,34.19L-70.36,36.01L-71.12,36.66L-70.81,38.55L-71.41,"
    "38.92L-72.15,42.25L-71.22,44.78L-71.66,44.97L-72.33,48.24L-73.42,49.32L-73.33,50.38L-72.31,5"
    "0.68L-71.91,52.01L-68.57,52.3L-70.85,52.9L-71.43,53.86L-74.95,52.26L-75.61,48.67L-74.13,46.9"
    "4L-75.64,46.65L-74.69,45.76L-74.35,44.1L-73.24,44.45L-72.72,42.38L-73.39,42.12L-73.7,43.37L-"
    "74.33,43.22L-73.22,39.26L-73.59,37.16L-73.17,37.12L-71.44,32.42L-71.49,28.86L-70.91,27.64L-7"
    "0.09,21.39L-70.37,18.35L-69.59,17.58ZM29.34,4.5L29.62,6.52L30.74,8.34L28.73,8.53L28.37,11.79"
    "L29.62,12.18L29.7,13.26L28.93,13.25L27.16,11.61L26.55,11.92L24.26,10.95L22.16,11.08L21.73,7."
    "29L20.09,6.94L19.02,7.99L17.47,8.07L16.33,5.88L12.18,5.79L13.6,4.5L14.58,4.97L16.01,3.54L16."
    "41,1.74L17.64,0.42L18.54,-4.2L19.47,-5.03L22.41,-4.03L22.84,-4.71L25.65,-5.26L27.37,-5.23L28"
    ".43,-4.29L29.72,-4.6L30.83,-3.51L30.77,-2.34L31.17,-2.2L29.88,-0.6L29.02,2.84L29.34,4.5ZM41."
    "59,1.68L40.99,0.86L40.98,-2.78L42.13,-4.23L44.96,-5L48.94,-9.45L48.95,-11.41L51.11,-12.02L50"
    ".55,-9.2L48.59,-5.34L41.59,1.68ZM39.2,4.68L37.77,3.68L37.7,3.1L33.9,0.95L33.89,-0.11L35.04,-"
    "1.91L34.01,-4.25L35.3,-5.51L36.16,-4.45L38.12,-3.6L39.56,-3.42L40.77,-4.26L41.86,-3.92L40.98"
    ",-2.78L40.99,0.86L41.59,1.68L40.26,2.57L39.2,4.68ZM24.57,-8.23L23.46,-8.95L23.55,-10.09L21.9"
    "4,-12.59L23.02,-15.68L23.89,-15.61L23.85,-20L25,-20L25,-22L36.87,-22L37.48,-18.61L38.41,-18L"
    "36.85,-16.96L36.27,-13.56L34.26,-10.63L33.97,-8.68L33.21,-12.18L32.74,-12.25L32.07,-11.97L32"
    ".4,-11.08L31.35,-9.81L30,-10.29L28.97,-9.4L26.75,-9.47L25.79,-10.41L25.07,-10.27L24.54,-8.92"
    "L23.89,-8.62L24.57,-8.23ZM23.84,-19.58L23.89,-15.61L23.02,-15.68L21.94,-12.59L22.86,-11.14L2"
    "1,-9.48L18.81,-8.98L17.96,-7.89L15.28,-7.42L14.98,-8.8L13.95,-9.55L14.17,-10.02L15.47,-9.98L"
    "14.6,-13.33L13.95,-13.35L13.54,-14.37L13.97,-15.68L15.25,-16.63L15.9,-20.39L15.1,-21.31L14.8"
    "5,-22.86L15.86,-23.41L23.84,-19.58ZM-71.71,-19.71L-71.71,-18.04L-74.46,-18.34L-72.33,-18.67L"
    "-73.19,-19.92L-71.71,-19.71ZM-71.71,-18.04L-71.59,-19.88L-69.95,-19.65L-68.32,-18.61L-68.69,"
    "-18.21L-70.67,-18.43L-71.4,-17.6L-71.71,-18.04ZM49.1,-46.4L46.68,-44.61L48.58,-41.81L47.82,-"
    "41.15L45.47,-42.5L39.96,-43.43L36.68,-45.24L38.23,-46.24L37.67,-46.64L39.15,-47.04L38.22,-47"
    ".1L38.26,-47.55L39.74,-47.9L40.07,-49.6L35.36,-50.58L35.02,-51.21L34.22,-51.26L34.39,-51.77L"
    "33.75,-52.34L31.79,-52.1L31.31,-53.07L32.69,-53.35L30.76,-54.81L30.87,-55.55L28.18,-56.17L27"
    ".29,-57.47L27.72,-57.79L27.42,-58.72L29.12,-60.03L28.07,-60.5L31.52,-62.87L30.04,-63.55L30.4"
    "4,-64.2L29.54,-64.95L30.22,-65.81L29.05,-66.94L29.98,-67.7L28.45,-68.36L28.59,-69.06L32.13,-"
    "69.91L41.06,-67.46L41.13,-66.79L38.38,-66L33.18,-66.63L34.81,-65.9L34.94,-64.41L37.01,-63.85"
    "L36.54,-64.76L37.18,-65.14L39.59,-64.52L40.44,-64.76L39.76,-65.5L42.09,-66.48L43.95,-66.07L4"
    "4.53,-66.76L43.7,-67.35L44.19,-67.95L43.45,-68.57L46.25,-68.25L46.82,-67.69L45.56,-67.57L45."
    "56,-67.01L46.35,-66.67L53.72,-68.86L54.47,-68.81L53.49,-68.2L58.8,-68.88L59.94,-68.28L61.08,"
    "-68.94L60.03,-69.52L60.55,-69.85L68.51,-68.09L69.18,-68.62L66.93,-69.45L67.26,-69.93L66.69,-"
    "71.03L69.94,-73.04L72.59,-72.78L72.8,-72.22L71.85,-71.41L72.79,-70.39L72.56,-69.02L73.67,-68"
    ".41L71.28,-66.32L72.42,-66.17L75.05,-67.76L74.47,-68.33L74.94,-68.99L73.84,-69.07L73.6,-69.6"
    "3L74.4,-70.63L73.1,-71.45L74.89,-72.12L74.66,-72.83L75.68,-72.3L75.29,-71.34L76.36,-71.15L75"
    ".9,-71.87L77.58,-72.27L81.5,-71.75L80.61,-72.58L80.51,-73.65L86.82,-73.94L86.01,-74.46L87.17"
    ",-75.12L100.76,-76.43L101.99,-77.29L104.35,-77.7L106.07,-77.37L104.7,-77.13L106.97,-76.97L10"
    "7.24,-76.48L111.08,-76.71L114.13,-75.85L113.89,-75.33L109.4,-74.18L113.02,-73.98L113.53,-73."
    "34L115.57,-73.75L123.2,-72.97L123.26,-73.74L126.98,-73.57L128.59,-73.04L129.05,-72.4L128.46,"
    "-71.98L131.29,-70.79L132.25,-71.84L133.86,-71.39L139.87,-71.49L139.15,-72.42L140.47,-72.85L1"
    "49.5,-72.2L152.97,-70.84L159,-70.87L159.83,-70.45L159.71,-69.72L160.94,-69.44L167.84,-69.58L"
    "169.58,-68.69L170.82,-69.01L170.01,-69.65L170.45,-70.1L175.72,-69.88L180,-68.96L180,-64.98L1"
    "77.41,-64.61L179.37,-62.98L179.23,-62.3L177.36,-62.52L173.68,-61.65L170.33,-59.88L168.9,-60."
    "57L166.29,-59.79L165.84,-60.16L163.54,-59.87L162.02,-58.24L163.19,-57.62L163.06,-56.16L162.1"
    "3,-56.12L161.7,-55.29L162.12,-54.86L160.37,-54.34L160.02,-53.2L158.53,-52.96L158.23,-51.94L1"
    "56.79,-51.01L155.43,-55.38L155.91,-56.77L156.81,-57.83L158.36,-58.06L163.67,-61.14L164.47,-6"
    "2.55L163.26,-62.47L162.66,-61.64L160.12,-60.54L159.3,-61.77L156.72,-61.43L154.22,-59.76L155."
    "04,-59.14L151.27,-58.78L151.34,-59.5L149.78,-59.66L148.54,-59.16L142.2,-59.04L135.13,-54.73L"
    "136.7,-54.6L138.16,-53.76L139.9,-54.19L141.35,-53.09L140.06,-48.45L134.87,-43.4L133.54,-42.8"
    "1L132.28,-43.28L130.78,-42.22L131.03,-44.97L133.1,-45.14L135.03,-48.48L130.99,-47.79L130.58,"
    "-48.73L129.4,-49.44L127.66,-49.76L125.95,-52.79L123.57,-53.46L120.18,-52.75L120.74,-51.96L11"
    "9.29,-50.14L117.88,-49.51L114.36,-50.25L110.66,-49.13L108.48,-49.28L106.89,-50.27L103.68,-50"
    ".09L102.26,-50.51L102.07,-51.26L98.86,-52.05L97.83,-51.01L98.23,-50.42L97.26,-49.73L92.23,-5"
    "0.8L87.36,-49.21L83.38,-51.07L81.95,-50.81L80.57,-51.39L80.04,-50.86L76.53,-54.18L76.89,-54."
    "49L73.43,-53.49L73.51,-54.04L71.18,-54.13L70.87,-55.17L69.07,-55.39L61.44,-54.01L60.98,-53.6"
    "6L61.7,-52.98L59.97,-51.96L61.59,-51.27L61.34,-50.8L56.78,-51.04L55.72,-50.62L52.33,-51.72L5"
    "0.77,-51.69L48.7,-50.61L48.58,-49.87L47.55,-50.45L46.47,-48.39L48.06,-47.74L49.1,-46.4ZM93.7"
    "8,-81.02L95.94,-81.25L100.19,-79.78L99.94,-78.88L97.76,-78.76L93.31,-79.43L92.55,-80.14L91.1"
    "8,-80.34L93.78,-81.02ZM102.84,-79.28L105.37,-78.71L105.08,-78.31L99.44,-77.92L101.26,-79.23L"
    "102.84,-79.28ZM138.83,-76.14L145.09,-75.56L144.3,-74.82L138.96,-74.61L136.97,-75.26L137.51,-"
    "75.95L138.83,-76.14ZM148.22,-75.35L150.73,-75.08L149.58,-74.69L146.12,-75.17L148.22,-75.35ZM"
    "139.86,-73.37L142.06,-73.86L143.6,-73.21L139.86,-73.37ZM44.85,-80.59L51.52,-80.7L47.59,-80.0"
    "1L46.5,-80.25L47.07,-80.56L44.85,-80.59ZM22.73,-54.33L19.66,-54.43L21.27,-55.19L22.76,-54.86"
    "L22.73,-54.33ZM53.51,-73.75L55.9,-74.63L55.63,-75.08L61.17,-76.25L68.16,-76.94L68.85,-76.54L"
    "58.48,-74.31L55.42,-72.37L55.62,-71.54L57.54,-70.72L53.68,-70.76L51.6,-71.47L51.46,-72.01L52"
    ".48,-72.23L52.44,-72.77L54.43,-73.63L53.51,-73.75ZM142.91,-53.7L143.24,-51.76L144.65,-48.98L"
    "143.17,-49.31L142.56,-47.86L143.53,-46.84L143.51,-46.14L142.75,-46.74L142.09,-45.97L142.18,-"
    "50.95L141.59,-51.94L141.68,-53.3L142.61,-53.76L142.21,-54.23L142.65,-54.37L142.91,-53.7ZM-17"
    "4.93,-67.21L-175.01,-66.58L-174.34,-66.34L-174.57,-67.06L-171.86,-66.91L-169.9,-65.98L-172.5"
    "3,-65.44L-172.96,-64.25L-176.21,-65.36L-178.36,-65.39L-178.9,-65.74L-178.69,-66.11L-179.88,-"
    "65.87L-179.43,-65.4L-180,-64.98L-180,-68.96L-174.93,-67.21ZM-178.69,-70.89L-180,-70.83L-180,"
    "-71.52L-177.58,-71.27L-178.69,-70.89ZM33.44,-45.97L36.53,-45.47L33.88,-44.36L33.33,-44.56L33"
    ".55,-45.03L32.45,-45.33L33.44,-45.97ZM-61.2,51.85L-58.55,51.1L-57.75,51.55L-59.4,52.2L-61.2,"
    "51.85ZM15.14,-79.67L16.99,-80.05L21.54,-78.96L19.03,-78.56L17.12,-76.81L15.91,-76.77L13.76,-"
    "77.38L14.67,-77.74L11.22,-78.87L10.44,-79.65L15.14,-79.67ZM31.1,-69.56L28.59,-69.06L29.02,-6"
    "9.77L27.73,-70.16L26.18,-69.83L24.74,-68.65L21.24,-69.37L20.03,-69.07L19.88,-68.41L17.99,-68"
    ".57L17.73,-68.01L16.77,-68.01L13.56,-64.79L13.92,-64.45L13.57,-64.05L12.58,-64.07L11.93,-63."
    "13L11.99,-61.8L12.63,-61.29L12.3,-60.12L11.03,-58.86L10.36,-59.47L8.38,-58.31L7.05,-58.08L5."
    "67,-58.59L4.99,-61.97L10.53,-64.49L14.76,-67.81L19.18,-69.82L23.02,-70.2L24.55,-71.03L28.17,"
    "-71.19L31.29,-70.45L30.01,-70.19L31.1,-69.56ZM27.41,-80.06L23.02,-79.4L17.37,-80.32L22.92,-8"
    "0.66L27.41,-80.06ZM24.72,-77.85L20.73,-77.68L21.42,-77.94L20.81,-78.25L22.88,-78.45L24.72,-7"
    "7.85ZM-46.76,-82.63L-38.62,-83.55L-27.1,-83.52L-20.85,-82.73L-31.9,-82.2L-22.07,-81.73L-23.1"
    "7,-81.15L-15.77,-81.91L-12.21,-81.29L-20.05,-80.18L-17.73,-80.13L-19.7,-78.75L-19.67,-77.64L"
    "-18.47,-76.99L-21.68,-76.63L-19.83,-76.1L-19.6,-75.25L-20.67,-75.16L-19.37,-74.3L-21.59,-74."
    "22L-20.43,-73.82L-20.76,-73.46L-23.57,-73.31L-22.3,-72.18L-24.79,-72.33L-22.13,-71.47L-21.75"
    ",-70.66L-23.54,-70.47L-25.54,-71.43L-25.2,-70.75L-26.36,-70.23L-22.35,-70.13L-27.75,-68.47L-"
    "31.78,-68.12L-34.2,-66.68L-39.81,-65.46L-41.19,-63.48L-42.82,-62.68L-42.42,-61.9L-43.38,-60."
    "1L-48.26,-60.86L-51.63,-63.63L-52.28,-65.18L-53.66,-66.1L-53.3,-66.84L-53.97,-67.19L-52.98,-"
    "68.36L-51.48,-68.73L-50.87,-69.93L-53.46,-69.28L-54.68,-69.61L-54.36,-70.82L-51.39,-70.57L-5"
    "5.83,-71.65L-54.72,-72.59L-58.59,-75.52L-61.27,-76.1L-68.5,-76.06L-71.4,-77.01L-66.76,-77.38"
    "L-73.3,-78.04L-73.16,-78.43L-65.71,-79.39L-65.32,-79.76L-68.02,-80.12L-62.23,-81.32L-62.65,-"
    "81.77L-57.21,-82.19L-53.04,-81.89L-50.39,-82.44L-44.52,-81.66L-46.9,-82.2L-46.76,-82.63ZM68."
    "94,48.62L70.56,49.26L70.28,49.71L68.75,49.77L68.94,48.62ZM124.97,8.89L127.34,8.4L125.09,9.39"
    "L124.97,8.89ZM16.34,28.58L16.82,28.08L18.46,29.05L19.89,28.46L19.9,24.77L20.89,26.83L21.61,2"
    "6.73L23.31,25.27L25.66,25.49L27.12,23.57L29.43,22.09L31.19,22.25L31.93,24.37L31.84,25.84L31."
    "04,25.73L30.69,26.74L31.28,27.29L32.83,26.74L32.2,28.75L28.22,32.77L25.78,33.94L22.57,33.86L"
    "20.07,34.8L18.38,34.14L17.93,32.61L18.22,31.66L16.34,28.58ZM28.98,28.96L28.07,28.85L27,29.88"
    "L28.11,30.55L29.33,29.26L28.98,28.96ZM28.98,28.96L29.33,29.26L28.11,30.55L27,29.88L28.07,28."
    "85L28.98,28.96ZM-117.13,-32.54L-114.72,-32.72L-111.02,-31.33L-106.51,-31.75L-103.94,-29.27L-"
    "103.11,-28.97L-102.48,-29.76L-101.66,-29.78L-99.02,-26.37L-97.14,-25.87L-97.87,-22.44L-95.9,"
    "-18.83L-94.43,-18.14L-91.41,-18.88L-90.77,-19.28L-90.28,-21L-87.05,-21.54L-86.85,-20.85L-87."
    "84,-18.26L-91,-17.82L-91,-17.25L-91.45,-17.25L-90.46,-16.07L-91.75,-16.07L-92.23,-14.54L-93."
    "88,-15.94L-96.56,-15.65L-103.5,-18.29L-105.49,-19.95L-105.27,-21.42L-106.03,-22.77L-112.23,-"
    "28.95L-113.15,-31.17L-114.78,-31.8L-114.94,-31.39L-114.67,-30.16L-111.62,-26.66L-110.66,-24."
    "3L-109.41,-23.36L-109.85,-22.82L-112.18,-24.74L-112.3,-26.01L-115.06,-27.72L-114.16,-28.57L-"
    "115.52,-29.56L-117.13,-32.54ZM-57.63,30.22L-56.98,30.11L-53.79,32.05L-53.21,32.73L-53.81,34."
    "4L-56.22,34.86L-58.43,33.91L-57.63,30.22ZM-53.37,33.77L-53.65,33.2L-53.21,32.73L-53.79,32.05"
    "L-56.98,30.11L-57.63,30.22L-53.65,26.92L-53.63,26.12L-54.13,25.55L-54.63,25.74L-54.29,24.02L"
    "-55.4,23.96L-55.8,22.36L-57.94,22.09L-58.17,20.18L-57.5,18.17L-58.28,17.27L-58.24,16.3L-60.1"
    "6,16.26L-60.5,13.78L-64.32,12.46L-65.4,11.57L-65.34,9.76L-66.65,9.93L-68.27,11.01L-70.55,11."
    "01L-70.48,9.49L-72.18,10.05L-73.23,9.46L-73.02,9.03L-73.99,7.52L-73.12,6.63L-72.89,5.27L-69."
    "89,4.3L-69.42,1.12L-70.02,-0.54L-69.22,-0.99L-69.8,-1.09L-69.82,-1.71L-67.54,-2.04L-67.07,-1"
    ".13L-65.55,-0.79L-63.37,-2.2L-64.27,-2.5L-64.82,-4.06L-63.09,-3.77L-60.97,-4.54L-60.73,-5.2L"
    "-59.98,-5.01L-59.54,-3.96L-59.97,-2.76L-59.03,-1.32L-56,-1.82L-55.97,-2.51L-52.94,-2.12L-51."
    "32,-4.2L-50.51,-1.9L-49.97,-1.74L-50.7,-0.22L-50.39,0.08L-48.62,0.24L-48.58,1.24L-47.82,0.58"
    "L-44.91,1.55L-44.58,2.69L-43.42,2.38L-39.98,2.87L-37.22,4.82L-35.6,5.15L-34.73,7.34L-35.13,9"
    "L-38.67,13.06L-39.27,17.87L-40.94,21.94L-41.99,22.97L-44.65,23.35L-47.65,24.89L-48.5,25.88L-"
    "48.89,28.67L-53.37,33.77ZM-69.53,10.95L-68.27,11.01L-66.65,9.93L-65.34,9.76L-65.4,11.57L-64."
    "32,12.46L-60.5,13.78L-60.16,16.26L-58.24,16.3L-58.28,17.27L-57.5,18.17L-57.85,19.97L-59.12,1"
    "9.36L-61.79,19.63L-62.69,22.25L-63.99,21.99L-64.38,22.8L-64.96,22.08L-66.27,21.83L-67.83,22."
    "87L-68.76,20.37L-68.44,19.41L-69.59,17.58L-68.96,16.5L-69.34,14.95L-68.67,12.56L-69.53,10.95"
    "ZM-69.89,4.3L-72.89,5.27L-73.12,6.63L-73.99,7.52L-73.02,9.03L-73.23,9.46L-72.18,10.05L-70.48"
    ",9.49L-70.55,11.01L-69.53,10.95L-68.67,12.56L-69.34,14.95L-68.96,16.5L-70.37,18.35L-76.01,14"
    ".65L-79.76,7.19L-81.25,6.14L-80.93,5.69L-81.41,4.74L-80.3,3.4L-80.44,4.43L-79.21,4.96L-78.64"
    ",4.55L-77.84,3L-75.54,1.56L-75.11,0.06L-73.07,2.31L-70.81,2.26L-70.05,2.73L-70.69,3.74L-69.8"
    "9,4.3ZM-66.88,-1.25L-67.54,-2.04L-69.82,-1.71L-69.8,-1.09L-69.22,-0.99L-70.02,-0.54L-69.42,1"
    ".12L-69.89,4.3L-70.69,3.74L-70.05,2.73L-70.81,2.26L-73.07,2.31L-75.11,0.06L-77.42,-0.4L-78.9"
    "9,-1.69L-77.13,-3.85L-77.88,-7.22L-77.24,-7.94L-77.47,-8.52L-75.67,-9.44L-74.91,-11.08L-73.4"
    "1,-11.23L-71.4,-12.38L-71.33,-11.78L-72.91,-10.45L-73.3,-9.15L-72.79,-9.09L-71.96,-6.99L-70."
    "09,-6.96L-69.39,-6.1L-67.34,-6.1L-67.82,-4.5L-67.3,-3.32L-67.81,-2.82L-66.88,-1.25ZM-77.35,-"
    "8.67L-77.24,-7.94L-77.88,-7.22L-78.18,-8.32L-79.12,-9L-80.38,-8.3L-80,-7.55L-80.89,-7.22L-81"
    ".72,-8.11L-82.85,-8.07L-82.93,-9.48L-81.44,-8.79L-79.02,-9.55L-77.35,-8.67ZM-82.55,-9.57L-82"
    ".97,-8.23L-84.98,-10.09L-85.11,-9.56L-85.66,-9.93L-85.94,-10.9L-83.66,-10.94L-82.55,-9.57ZM-"
    "83.66,-10.94L-85.71,-11.09L-87.67,-12.91L-84.92,-14.79L-83.15,-15L-83.66,-10.94ZM-83.15,-15L"
    "-84.92,-14.79L-87.32,-12.98L-87.86,-13.89L-89.35,-14.42L-87.9,-15.86L-84.98,-16L-83.15,-15ZM"
    "-89.35,-14.42L-87.72,-13.79L-87.9,-13.15L-90.1,-13.74L-89.35,-14.42ZM-92.23,-14.54L-91.75,-1"
    "6.07L-90.46,-16.07L-91.45,-17.25L-91,-17.25L-91,-17.82L-89.14,-17.81L-89.23,-15.89L-88.23,-1"
    "5.73L-89.35,-14.42L-90.1,-13.74L-92.23,-14.54ZM-89.14,-17.81L-88.11,-18.35L-88.93,-15.89L-89"
    ".14,-17.81ZM-60.73,-5.2L-60.97,-4.54L-63.09,-3.77L-64.82,-4.06L-64.27,-2.5L-63.37,-2.2L-66.3"
    "3,-0.72L-67.81,-2.82L-67.3,-3.32L-67.82,-4.5L-67.34,-6.1L-69.39,-6.1L-70.09,-6.96L-71.96,-6."
    "99L-72.79,-9.09L-73.3,-9.15L-72.91,-10.45L-71.33,-11.78L-71.95,-11.42L-71.63,-10.45L-72.07,-"
    "9.87L-71.26,-9.14L-71.4,-10.97L-70.16,-11.38L-69.94,-12.16L-68.19,-10.55L-66.23,-10.65L-64.8"
    "9,-10.08L-64.32,-10.64L-61.88,-10.72L-62.73,-10.42L-59.76,-8.37L-61.41,-5.96L-60.73,-5.2ZM-5"
    "6.54,-1.9L-58.54,-1.27L-59.65,-1.79L-59.98,-5.01L-61.41,-5.96L-59.76,-8.37L-57.15,-5.97L-58."
    "04,-4.06L-56.54,-1.9ZM-54.52,-2.31L-55.97,-2.51L-56,-1.82L-56.54,-1.9L-57.6,-3.33L-58.04,-4."
    "06L-57.15,-5.97L-53.96,-5.76L-54.48,-4.9L-54.01,-3.62L-54.52,-2.31ZM-51.66,-4.16L-52.94,-2.1"
    "2L-54.52,-2.31L-54.01,-3.62L-54.48,-4.9L-53.96,-5.76L-51.66,-4.16ZM6.19,-49.46L8.1,-49.02L7."
    "47,-47.62L6.04,-46.73L6.84,-45.99L7.44,-43.69L6.53,-43.13L3.1,-43.08L2.99,-42.47L1.83,-42.34"
    "L-1.9,-43.42L-1.19,-46.01L-2.96,-47.57L-4.49,-47.95L-4.59,-48.68L-1.62,-48.64L-1.93,-49.78L-"
    "0.99,-49.35L1.34,-50.13L1.64,-50.95L2.51,-51.15L4.29,-49.91L6.19,-49.46ZM-75.37,0.15L-75.54,"
    "1.56L-77.84,3L-78.64,4.55L-79.21,4.96L-80.44,4.43L-79.77,2.66L-80.97,2.25L-80.93,1.06L-80.09"
    ",-0.77L-78.86,-1.38L-75.37,0.15ZM-82.27,-23.19L-78.35,-22.51L-74.18,-20.28L-77.76,-19.86L-77"
    ".09,-20.41L-78.14,-20.74L-78.72,-21.6L-82.17,-22.39L-81.8,-22.64L-84.97,-21.9L-82.27,-23.19Z"
    "M31.19,22.25L28.02,21.49L25.26,17.74L27.04,17.94L28.95,16.04L30.27,15.51L32.85,16.71L32.66,2"
    "0.3L31.19,22.25ZM29.43,22.09L27.12,23.57L25.66,25.49L23.31,25.27L21.61,26.73L20.89,26.83L19."
    "9,24.77L19.9,21.85L20.88,21.81L20.91,18.25L25.26,17.74L28.02,21.49L29.43,22.09ZM19.9,24.77L1"
    "9.89,28.46L18.46,29.05L16.82,28.08L16.34,28.58L15.21,27.09L14.26,22.11L11.73,17.3L13.46,16.9"
    "7L14.06,17.42L18.26,17.31L21.38,17.93L24.03,17.3L25.08,17.58L23.58,18.28L23.2,17.87L20.91,18"
    ".25L20.88,21.81L19.9,21.85L19.9,24.77ZM-16.71,-13.59L-17.63,-14.73L-16.12,-16.46L-14.58,-16."
    "6L-12.17,-14.62L-11.51,-12.44L-16.68,-12.38L-16.84,-13.15L-13.84,-13.51L-16.71,-13.59ZM-11.5"
    "1,-12.44L-12.17,-14.62L-11.67,-15.39L-5.54,-15.5L-6.45,-24.96L-4.92,-24.97L3.15,-19.69L3.16,"
    "-19.06L4.27,-19.16L4.27,-16.85L3.64,-15.57L-1.07,-14.97L-4.01,-13.47L-5.22,-11.71L-5.4,-10.3"
    "7L-8.03,-10.21L-9.13,-12.31L-10.17,-11.84L-11.51,-12.44ZM-17.06,-21L-12.93,-21.33L-12.87,-23"
    ".28L-11.94,-23.37L-11.97,-25.93L-8.69,-25.88L-8.68,-27.4L-4.92,-24.97L-6.45,-24.96L-5.54,-15"
    ".5L-11.67,-15.39L-12.17,-14.62L-14.58,-16.6L-16.46,-16.14L-16.28,-20.09L-17.06,-21ZM2.69,-6."
    "26L1.87,-6.14L1.66,-9.13L0.77,-10.47L1.45,-11.55L2.85,-12.24L3.8,-10.73L2.72,-8.51L2.69,-6.2"
    "6ZM14.85,-22.86L15.1,-21.31L15.9,-20.39L15.25,-16.63L13.97,-15.68L13.54,-14.37L13.95,-13.35L"
    "14.6,-13.33L14.18,-12.48L13.08,-13.6L12.3,-13.04L10.99,-13.39L9.01,-12.83L5.44,-13.87L4.11,-"
    "13.53L3.61,-11.66L2.85,-12.24L2.15,-11.94L2.18,-12.63L1.02,-12.85L0.37,-14.93L3.64,-15.57L4."
    "27,-16.85L4.27,-19.16L12,-23.47L14.14,-22.49L14.85,-22.86ZM2.69,-6.26L2.72,-8.51L3.71,-10.06"
    "L3.68,-12.55L4.37,-13.75L9.01,-12.83L10.99,-13.39L12.3,-13.04L13.08,-13.6L14.58,-12.09L11.75"
    ",-6.98L11.06,-6.64L10.12,-7.04L9.23,-6.44L8.5,-4.77L5.9,-4.26L4.33,-6.27L2.69,-6.26ZM14.5,-1"
    "2.86L15.47,-9.98L14.17,-10.02L13.95,-9.55L15.44,-7.69L14.54,-6.23L14.48,-4.73L15.86,-3.01L15"
    ".94,-1.73L14.34,-2.23L9.65,-2.28L9.8,-3.07L8.49,-4.5L8.76,-5.48L10.12,-7.04L11.06,-6.64L11.7"
    "5,-6.98L14.42,-11.57L14.5,-12.86ZM0.9,-11L1.66,-9.13L1.87,-6.14L1.06,-5.93L-0.05,-10.71L0.9,"
    "-11ZM0.02,-11.02L1.06,-5.93L-1.96,-4.71L-2.86,-4.99L-3.24,-6.25L-2.56,-8.22L-2.94,-10.96L0.0"
    "2,-11.02ZM-8.03,-10.21L-6.21,-10.52L-4.33,-9.61L-2.83,-9.64L-2.56,-8.22L-3.24,-6.25L-2.86,-4"
    ".99L-4.65,-5.17L-7.71,-4.36L-7.57,-5.71L-8.6,-6.47L-7.83,-8.58L-8.03,-10.21ZM-13.7,-12.59L-1"
    "0.17,-11.84L-9.13,-12.31L-8.03,-10.21L-7.83,-8.58L-8.28,-7.69L-9.21,-7.31L-9.76,-8.54L-10.51"
    ",-8.35L-11.12,-10.05L-12.43,-9.84L-13.25,-8.9L-15.13,-11.04L-13.74,-11.81L-13.7,-12.59ZM-16."
    "68,-12.38L-13.7,-12.59L-13.74,-11.81L-15.13,-11.04L-16.68,-12.38ZM-8.44,-7.69L-8.6,-6.47L-7."
    "57,-5.71L-7.71,-4.36L-11.44,-6.79L-10.23,-8.41L-9.76,-8.54L-9.21,-7.31L-8.44,-7.69ZM-13.25,-"
    "8.9L-12.43,-9.84L-11.12,-10.05L-10.23,-8.41L-11.44,-6.79L-12.95,-7.8L-13.25,-8.9ZM-5.4,-10.3"
    "7L-4.28,-13.23L-1.07,-14.97L0.37,-14.93L1.02,-12.85L2.18,-12.63L1.94,-11.64L0.9,-11L-2.94,-1"
    "0.96L-2.83,-9.64L-4.33,-9.61L-5.4,-10.37ZM27.37,-5.23L24.41,-5.11L22.84,-4.71L22.41,-4.03L19"
    ".47,-5.03L18.45,-3.5L17.13,-3.73L16.01,-2.27L14.46,-5.45L15.28,-7.42L17.96,-7.89L18.81,-8.98"
    "L21,-9.48L22.86,-11.14L23.55,-10.09L23.46,-8.95L27.37,-5.23ZM18.45,-3.5L17.64,0.42L16.41,1.7"
    "4L16.01,3.54L14.58,4.97L12.62,4.44L11.91,5.04L11.09,3.98L11.86,3.43L11.48,2.77L12.58,1.95L13"
    ".99,2.47L14.43,1.33L13.84,-0.04L14.28,-1.2L13.28,-1.31L13.08,-2.27L15.94,-1.73L17.13,-3.73L1"
    "8.45,-3.5ZM11.28,-2.26L12.95,-2.32L13.28,-1.31L14.28,-1.2L13.84,-0.04L14.43,1.33L13.99,2.47L"
    "12.58,1.95L11.48,2.77L11.86,3.43L11.09,3.98L8.8,1.11L9.49,-1.01L11.29,-1.06L11.28,-2.26ZM9.6"
    "5,-2.28L11.28,-2.26L11.29,-1.06L9.49,-1.01L9.65,-2.28ZM30.74,8.34L33.23,9.68L33.31,12.44L32."
    "69,13.71L33.21,13.97L30.18,14.8L30.27,15.51L28.95,16.04L27.04,17.94L23.22,17.52L21.89,16.08L"
    "21.93,12.9L24.02,12.91L23.91,10.93L25.75,11.78L27.16,11.61L28.93,13.25L29.7,13.26L29.62,12.1"
    "8L28.37,11.79L28.45,9.16L29,8.41L30.74,8.34ZM32.76,9.23L33.74,9.42L34.28,10.16L34.56,13.58L3"
    "5.69,14.61L35.77,15.9L35.03,16.8L34.38,16.18L34.46,14.61L32.69,13.71L33.49,10.53L32.76,9.23Z"
    "M34.56,11.52L37.47,11.57L40.32,10.32L40.78,14.69L39.45,16.72L37.41,17.59L34.79,19.78L35.56,2"
    "2.09L35.46,24.12L33.01,25.36L32.57,25.73L32.83,26.74L32.07,26.73L31.19,22.25L32.66,20.3L32.8"
    "5,16.71L30.34,15.88L30.18,14.8L33.21,13.97L34.46,14.61L34.38,16.18L35.03,16.8L35.77,15.9L35."
    "69,14.61L34.56,13.58L34.56,11.52ZM32.07,26.73L31.28,27.29L30.69,26.74L31.04,25.73L31.84,25.8"
    "4L32.07,26.73ZM12.32,6.1L16.33,5.88L17.47,8.07L19.02,7.99L20.09,6.94L21.73,7.29L22.16,11.08L"
    "24.02,11.24L24.02,12.91L21.93,12.9L21.89,16.08L23.22,17.52L21.38,17.93L18.26,17.31L14.06,17."
    "42L13.46,16.97L11.73,17.3L12.18,14.45L13.74,11.3L12.32,6.1ZM30.47,2.41L30.75,3.36L29.34,4.5L"
    "29.02,2.84L30.47,2.41ZM35.72,-32.71L34.97,-31.87L35.42,-31.1L34.92,-29.5L34.27,-31.22L35.1,-"
    "33.08L35.82,-33.28L35.72,-32.71ZM49.54,12.47L50.38,15.71L49.67,15.71L49.77,16.88L47.1,24.94L"
    "45.41,25.6L44.04,24.99L43.35,22.78L43.43,21.34L44.46,19.44L43.96,17.41L44.45,16.22L46.31,15."
    "78L47.71,14.59L49.19,12.04L49.54,12.47ZM9.48,-30.31L9.06,-32.1L7.61,-33.34L7.52,-34.1L8.14,-"
    "34.66L8.42,-36.95L9.51,-37.35L10.21,-37.23L10.18,-36.72L11.03,-37.09L10.6,-36.41L10.81,-34.8"
    "3L10.15,-34.33L11.49,-33.14L11.43,-32.37L9.95,-31.38L9.97,-30.54L9.48,-30.31ZM-8.68,-27.4L-8"
    ".67,-28.84L-5.24,-30L-3.69,-30.9L-3.65,-31.64L-1.31,-32.26L-2.17,-35.17L-1.21,-35.71L1.47,-3"
    "6.61L8.42,-36.95L8.14,-34.66L7.52,-34.1L7.61,-33.34L9.06,-32.1L9.81,-29.42L9.32,-26.09L10.3,"
    "-24.38L10.77,-24.56L12,-23.47L5.68,-19.6L3.16,-19.06L3.15,-19.69L-8.68,-27.4ZM35.55,-32.39L3"
    "6.83,-32.31L38.79,-33.38L39.2,-32.16L37,-31.51L38,-30.51L36.07,-29.2L34.92,-29.5L35.55,-32.3"
    "9ZM51.58,-24.25L54.01,-24.12L56.07,-26.06L56.26,-25.71L56.4,-24.92L55.89,-24.92L55.98,-24.13"
    "L55.01,-22.5L52,-23L51.58,-24.25ZM47.97,-29.98L48.42,-28.55L46.57,-29.1L47.3,-30.06L47.97,-2"
    "9.98ZM39.2,-32.16L38.79,-33.38L41.01,-34.42L41.29,-36.36L42.78,-37.39L44.77,-37.17L46.08,-35"
    ".68L45.42,-33.97L47.33,-32.47L48.57,-29.93L47.3,-30.06L46.57,-29.1L44.71,-29.18L41.89,-31.19"
    "L39.2,-32.16ZM55.21,-22.71L55.89,-24.92L56.4,-24.92L59.81,-22.31L57.83,-20.24L57.69,-18.94L5"
    "4.79,-16.95L53.11,-16.65L52,-19L55,-20L55.67,-22L55.21,-22.71ZM102.58,-12.19L102.35,-13.39L1"
    "02.99,-14.23L106.04,-13.88L106.5,-14.57L107.61,-13.54L107.49,-12.34L105.81,-11.57L106.25,-10"
    ".96L103.5,-10.63L102.58,-12.19ZM105.22,-14.27L102.99,-14.23L102.35,-13.39L102.58,-12.19L100."
    "83,-12.63L100.98,-13.41L100.1,-13.41L99.22,-9.24L99.87,-9.21L100.46,-7.43L102.14,-6.22L101.1"
    "5,-5.69L98.15,-8.35L99.59,-11.89L98.19,-15.12L98.9,-16.18L97.38,-18.45L98.25,-19.71L100.12,-"
    "20.42L100.61,-19.51L101.28,-19.46L101.06,-17.51L103.2,-18.31L104.72,-17.43L104.78,-16.44L105"
    ".59,-15.57L105.22,-14.27ZM107.38,-14.2L106.5,-14.57L106.04,-13.88L105.22,-14.27L105.59,-15.5"
    "7L103.96,-18.24L101.06,-17.51L101.28,-19.46L100.61,-19.51L100.12,-20.42L101.18,-21.44L101.8,"
    "-21.17L101.65,-22.32L102.17,-22.46L103.2,-20.77L104.44,-20.76L104.82,-19.89L103.9,-19.27L105"
    ".09,-18.67L107.31,-15.91L107.38,-14.2ZM100.12,-20.42L98.25,-19.71L97.38,-18.45L98.9,-16.18L9"
    "8.19,-15.12L99.59,-11.89L98.55,-9.93L98.51,-13.12L97.16,-16.93L95.37,-15.71L94.19,-16.04L94."
    "32,-18.21L93.66,-19.73L92.37,-20.67L92.3,-21.48L93.17,-22.28L93.33,-24.08L94.11,-23.85L95.12"
    ",-26.57L96.42,-27.26L97.13,-27.08L97.33,-28.26L98.68,-27.51L98.67,-25.92L97.72,-25.08L97.6,-"
    "23.9L98.66,-24.06L98.9,-23.14L99.53,-22.95L99.24,-22.12L100.42,-21.56L101.15,-21.85L100.12,-"
    "20.42ZM104.33,-10.49L106.25,-10.96L105.81,-11.57L107.49,-12.34L107.56,-15.2L105.09,-18.67L10"
    "3.9,-19.27L104.82,-19.89L104.44,-20.76L103.2,-20.77L102.17,-22.46L105.33,-23.35L108.05,-21.5"
    "5L106.72,-20.7L105.66,-19.06L108.88,-15.28L109.2,-11.67L105.16,-8.6L105.08,-9.92L104.33,-10."
    "49ZM130.64,-42.4L129.67,-41.6L129.71,-40.88L127.53,-39.76L127.39,-39.21L128.21,-38.37L125.28"
    ",-37.67L124.71,-38.11L125.39,-39.39L124.27,-39.93L125.08,-40.57L126.87,-41.82L128.21,-41.47L"
    "128.05,-41.99L129.99,-42.99L130.64,-42.4ZM126.17,-37.75L128.35,-38.61L129.46,-36.78L129.09,-"
    "35.08L126.49,-34.39L126.12,-36.73L126.86,-36.89L126.17,-37.75ZM87.75,-49.3L92.23,-50.8L97.26"
    ",-49.73L98.23,-50.42L97.83,-51.01L98.86,-52.05L102.07,-51.26L102.26,-50.51L103.68,-50.09L106"
    ".89,-50.27L108.48,-49.28L110.66,-49.13L114.36,-50.25L116.68,-49.89L115.49,-48.14L115.74,-47."
    "73L118.06,-48.07L119.77,-47.05L117.42,-46.67L113.46,-44.81L111.87,-45.1L111.35,-44.46L111.83"
    ",-43.74L110.41,-42.87L104.96,-41.6L100.85,-42.66L96.35,-42.73L95.31,-44.24L90.95,-45.29L90.5"
    "9,-45.72L90.97,-46.89L90.28,-47.69L88.01,-48.6L87.75,-49.3ZM97.33,-28.26L97.13,-27.08L96.42,"
    "-27.26L95.12,-26.57L94.11,-23.85L93.33,-24.08L93.17,-22.28L92.67,-22.04L92.15,-23.63L91.71,-"
    "22.99L91.16,-23.5L92.38,-24.98L89.92,-25.27L89.83,-25.97L88.56,-26.45L88.21,-25.77L88.93,-25"
    ".24L88.08,-24.5L88.7,-24.23L88.89,-21.69L86.98,-21.5L86.5,-20.15L85.06,-19.48L82.19,-16.56L8"
    "0.32,-15.9L79.86,-10.36L77.54,-7.97L76.59,-8.9L73.53,-15.99L72.63,-21.36L70.47,-20.88L69.16,"
    "-22.09L69.64,-22.45L69.35,-22.84L68.18,-23.69L68.84,-24.36L71.04,-24.36L69.51,-26.94L70.62,-"
    "27.99L71.78,-27.91L75.26,-32.27L74.45,-32.76L73.75,-34.32L74.24,-34.75L76.87,-34.65L77.84,-3"
    "5.49L78.91,-34.32L79.21,-32.99L79.18,-32.48L78.46,-32.62L78.74,-31.52L81.11,-30.18L80.09,-28"
    ".79L83.3,-27.36L88.06,-26.41L88.12,-27.88L88.73,-28.09L88.84,-27.1L89.74,-26.72L92.03,-26.84"
    "L91.7,-27.77L94.57,-29.28L96.12,-29.45L96.59,-28.83L96.25,-28.41L97.33,-28.26ZM92.67,-22.04L"
    "92.37,-20.67L91.42,-22.77L90.5,-22.81L90.27,-21.84L89.03,-22.06L88.7,-24.23L88.08,-24.5L88.9"
    "3,-25.24L88.21,-25.77L88.56,-26.45L89.83,-25.97L89.92,-25.27L92.38,-24.98L91.16,-23.5L91.71,"
    "-22.99L92.15,-23.63L92.67,-22.04ZM91.7,-27.77L92.03,-26.84L88.84,-27.1L90.02,-28.3L91.7,-27."
    "77ZM88.12,-27.88L88.06,-26.41L87.23,-26.4L80.09,-28.79L81.53,-30.42L85.82,-28.2L88.12,-27.88"
    "ZM77.84,-35.49L76.87,-34.65L74.24,-34.75L73.75,-34.32L74.45,-32.76L75.26,-32.27L71.78,-27.91"
    "L70.62,-27.99L69.51,-26.94L71.04,-24.36L68.84,-24.36L68.18,-23.69L66.37,-25.43L61.5,-25.08L6"
    "1.87,-26.24L63.32,-26.76L62.73,-28.26L60.87,-29.83L62.55,-29.32L66.35,-29.89L66.94,-31.3L69."
    "32,-31.9L69.26,-32.5L70.32,-33.36L69.93,-34.02L70.88,-33.99L71.61,-35.15L71.26,-36.07L71.85,"
    "-36.51L75.16,-37.13L76.19,-35.9L77.84,-35.49ZM66.52,-37.36L69.2,-37.15L70.81,-38.49L71.84,-3"
    "6.74L73.26,-37.5L75.16,-37.13L71.26,-36.07L71.61,-35.15L70.88,-33.99L69.93,-34.02L70.32,-33."
    "36L69.26,-32.5L69.32,-31.9L66.94,-31.3L66.35,-29.89L62.55,-29.32L60.87,-29.83L61.78,-30.74L6"
    "0.54,-32.98L61.21,-35.65L62.98,-35.4L64.55,-36.31L64.75,-37.11L65.75,-37.66L66.52,-37.36ZM67"
    ".83,-37.14L68.39,-38.16L68.18,-38.9L67.44,-39.14L67.7,-39.58L68.54,-39.53L69.33,-40.73L70.67"
    ",-40.96L70.46,-40.5L71.01,-40.24L69.56,-40.1L69.46,-39.53L73.68,-39.43L73.93,-38.51L74.86,-3"
    "8.38L74.98,-37.42L73.26,-37.5L71.84,-36.74L70.81,-38.49L69.2,-37.15L67.83,-37.14ZM70.96,-42."
    "27L71.84,-42.85L73.49,-42.5L74.21,-43.3L80.26,-42.35L76.9,-41.07L76.53,-40.43L74.78,-40.37L7"
    "3.68,-39.43L69.46,-39.53L69.56,-40.1L71.77,-40.15L73.06,-40.87L70.42,-41.52L70.96,-42.27ZM52"
    ".5,-41.78L54.08,-42.32L55.46,-41.26L57.1,-41.32L56.93,-41.83L58.63,-42.75L59.98,-42.22L60.47"
    ",-41.22L61.88,-41.08L62.37,-40.05L64.17,-38.89L66.55,-37.97L66.52,-37.36L65.75,-37.66L64.75,"
    "-37.11L64.55,-36.31L62.23,-35.27L61.21,-35.65L61.12,-36.49L57.33,-38.03L55.51,-37.96L53.92,-"
    "37.2L53.88,-38.95L53.1,-39.29L53.36,-39.98L52.69,-40.03L52.92,-40.88L54.74,-40.95L53.72,-42."
    "12L52.92,-41.87L52.81,-41.14L52.5,-41.78ZM48.57,-29.93L47.33,-32.47L45.42,-33.97L46.08,-35.6"
    "8L44.23,-37.97L44.11,-39.43L44.79,-39.71L46.14,-38.74L48.06,-39.58L48.01,-38.79L49.2,-37.58L"
    "50.84,-36.87L53.83,-36.97L56.62,-38.12L61.12,-36.49L60.54,-32.98L61.78,-30.74L60.87,-29.83L6"
    "2.73,-28.26L63.32,-26.76L61.87,-26.24L61.5,-25.08L57.4,-25.74L56.97,-26.97L54.72,-26.48L53.4"
    "9,-26.81L51.52,-27.87L50.12,-30.15L48.57,-29.93ZM35.72,-32.71L36.61,-34.2L35.91,-35.41L36.74"
    ",-36.82L42.35,-37.23L41.29,-36.36L41.01,-34.42L36.83,-32.31L35.72,-32.71ZM46.51,-38.77L43.66"
    ",-40.25L43.58,-41.09L45.56,-40.81L46.51,-38.77ZM11.03,-58.86L12.3,-60.12L12.63,-61.29L11.99,"
    "-61.8L11.93,-63.13L12.58,-64.07L13.57,-64.05L13.92,-64.45L13.56,-64.79L16.77,-68.01L17.73,-6"
    "8.01L17.99,-68.57L19.88,-68.41L20.03,-69.07L20.65,-69.11L23.54,-67.94L23.9,-66.01L22.18,-65."
    "72L21.21,-65.03L21.37,-64.41L17.85,-62.75L17.12,-61.34L18.79,-60.08L17.87,-58.95L16.83,-58.7"
    "2L15.88,-56.1L14.67,-56.2L14.1,-55.41L12.94,-55.36L11.03,-58.86ZM28.18,-56.17L30.87,-55.55L3"
    "0.76,-54.81L32.69,-53.35L31.31,-53.07L31.79,-52.1L30.93,-52.04L30.56,-51.32L25.33,-51.91L23."
    "53,-51.58L23.48,-53.91L25.54,-54.28L26.49,-55.62L28.18,-56.17ZM31.79,-52.1L33.75,-52.34L34.3"
    "9,-51.77L34.22,-51.26L35.02,-51.21L35.36,-50.58L40.07,-49.6L39.74,-47.9L34.96,-46.27L35.01,-"
    "45.74L31.68,-46.71L30.75,-46.58L29.6,-45.29L28.68,-45.3L28.23,-45.49L28.86,-46.44L30.02,-46."
    "42L28.67,-48.12L27.52,-48.47L24.87,-47.74L22.71,-47.88L22.09,-48.42L22.78,-49.03L22.52,-49.4"
    "8L23.92,-50.42L23.53,-51.58L25.33,-51.91L30.56,-51.32L30.93,-52.04L31.79,-52.1ZM23.48,-53.91"
    "L23.8,-52.69L23.2,-52.49L24.03,-50.71L22.52,-49.48L22.78,-49.03L21.61,-49.47L19.83,-49.22L17"
    ".55,-50.36L16.18,-50.42L15.02,-51.11L14.07,-52.98L14.12,-53.76L17.62,-54.85L23.48,-53.91ZM16"
    ".98,-48.12L16.01,-46.68L14.63,-46.43L12.15,-47.12L11.05,-46.75L9.48,-47.1L9.9,-47.58L12.93,-"
    "47.47L12.88,-48.29L13.6,-48.88L16.5,-48.79L16.98,-48.12ZM22.09,-48.42L22.71,-47.88L21.02,-46"
    ".32L18.46,-45.76L16.2,-46.85L16.98,-48.12L17.86,-47.76L20.8,-48.62L22.09,-48.42ZM26.62,-48.2"
    "2L28.67,-48.12L30.02,-46.42L28.86,-46.44L28.23,-45.49L28.13,-46.81L26.62,-48.22ZM28.23,-45.4"
    "9L29.6,-45.29L28.84,-44.91L28.56,-43.71L27.24,-44.18L22.94,-43.82L22.71,-44.58L21.56,-44.77L"
    "20.22,-46.13L23.14,-48.1L24.87,-47.74L26.62,-48.22L28.13,-46.81L28.23,-45.49ZM26.49,-55.62L2"
    "5.54,-54.28L23.48,-53.91L22.76,-54.86L21.27,-55.19L21.06,-56.03L24.86,-56.37L26.49,-55.62ZM2"
    "7.29,-57.47L28.18,-56.17L26.49,-55.62L24.86,-56.37L21.06,-56.03L21.58,-57.41L22.52,-57.75L23"
    ".32,-57.01L24.12,-57.03L24.31,-57.79L25.16,-57.97L27.29,-57.47ZM27.98,-59.48L27.29,-57.47L24"
    ".31,-57.79L24.43,-58.38L23.43,-58.61L23.34,-59.19L27.98,-59.48ZM14.12,-53.76L15.02,-51.11L12"
    ".24,-50.27L13.6,-48.88L12.88,-48.29L12.93,-47.47L7.47,-47.62L8.1,-49.02L6.66,-49.2L6.04,-50."
    "13L5.99,-51.85L6.84,-52.23L7.1,-53.69L8.12,-53.53L8.8,-54.02L8.53,-54.96L9.92,-54.98L10.94,-"
    "54.01L12.52,-54.47L14.12,-53.76ZM22.66,-44.23L22.94,-43.82L27.24,-44.18L28.56,-43.71L27.67,-"
    "42.58L28,-42.01L26.12,-41.83L26.11,-41.33L22.95,-41.34L22.38,-42.32L22.99,-43.21L22.66,-44.2"
    "3ZM22.95,-41.34L26.6,-41.56L26.06,-40.82L23.71,-40.69L24.41,-40.12L22.63,-40.26L24.04,-37.66"
    "L23.12,-37.92L23.41,-37.41L22.77,-37.31L23.15,-36.42L22.49,-36.41L21.67,-36.84L20.15,-39.62L"
    "21.02,-40.84L22.95,-41.34ZM44.77,-37.17L36.74,-36.82L36.15,-35.82L35.78,-36.27L36.16,-36.65L"
    "34.71,-36.8L34.03,-36.22L30.62,-36.68L29.7,-36.14L27.64,-36.66L26.32,-38.21L26.8,-38.99L26.1"
    "7,-39.46L27.28,-40.42L28.82,-40.46L29.24,-41.22L31.15,-41.09L33.51,-42.02L35.17,-42.04L38.35"
    ",-40.95L42.62,-41.58L44.79,-39.71L44.11,-39.43L44.77,-37.17ZM26.12,-41.83L28,-42.01L28.99,-4"
    "1.3L26.36,-40.15L26.06,-40.82L26.6,-41.56L26.12,-41.83ZM21.02,-40.84L20.15,-39.62L19.41,-40."
    "25L19.3,-42.2L19.74,-42.69L20.52,-42.22L21.02,-40.84ZM16.56,-46.5L18.83,-45.91L19.39,-45.24L"
    "19.01,-44.86L15.96,-45.23L15.75,-44.82L18.45,-42.48L16.02,-43.51L14.9,-45.08L13.66,-45.14L15"
    ".33,-45.45L16.56,-46.5ZM9.59,-47.53L10.36,-46.48L7.27,-45.78L6.02,-46.27L6.74,-47.54L9.59,-4"
    "7.53ZM6.16,-50.8L5.67,-49.53L2.51,-51.15L4.97,-51.48L6.16,-50.8ZM6.91,-53.48L6.84,-52.23L5.9"
    "9,-51.85L6.16,-50.8L4.97,-51.48L3.31,-51.35L4.71,-53.09L6.91,-53.48ZM-9.03,-41.88L-8.26,-42."
    "28L-6.39,-41.38L-7.5,-39.63L-7.03,-38.08L-7.86,-36.84L-8.9,-36.87L-8.84,-38.27L-9.53,-38.74L"
    "-8.77,-40.76L-9.03,-41.88ZM-7.45,-37.1L-7.03,-38.08L-7.5,-39.63L-6.39,-41.38L-8.26,-42.28L-9"
    ".03,-41.88L-9.39,-43.03L-7.98,-43.75L-1.9,-43.42L0.34,-42.58L2.99,-42.47L3.04,-41.89L2.09,-4"
    "1.23L0.81,-41.01L-0.28,-39.31L0.11,-38.74L-2.15,-36.67L-4.37,-36.68L-5.38,-35.95L-7.45,-37.1"
    "ZM-6.2,-53.87L-6.03,-53.15L-6.79,-52.26L-9.98,-51.82L-9.17,-52.86L-9.69,-53.88L-7.57,-55.13L"
    "-7.57,-54.06L-6.2,-53.87ZM165.78,21.08L167.12,22.16L165.47,21.68L164.03,20.11L165.78,21.08ZM"
    "176.89,40.07L176.01,41.29L175.24,41.69L174.65,41.28L175.23,40.46L173.82,39.51L174.57,38.8L17"
    "4.7,37.38L172.64,34.53L174.33,35.27L175.96,37.56L178.52,37.7L177.97,39.17L177.21,39.15L176.8"
    "9,40.07ZM169.67,43.56L172.8,40.49L173.25,41.33L173.96,40.93L174.25,41.35L172.71,43.37L173.08"
    ",43.85L171.45,44.24L170.62,45.91L169.33,46.64L166.68,46.22L167.05,45.11L169.67,43.56ZM147.69"
    ",40.81L148.29,40.88L147.91,43.21L146.05,43.55L144.74,40.7L146.36,41.14L147.69,40.81ZM126.15,"
    "32.22L124.22,32.96L123.66,33.89L119.89,33.98L118.02,35.06L116.63,35.03L115.03,34.2L115.8,32."
    "21L113.34,26.12L113.78,26.55L113.44,25.62L114.23,26.3L113.39,24.38L113.74,22.48L114.15,21.76"
    "L114.23,22.52L116.71,20.7L120.86,19.68L123.01,16.41L123.43,17.27L123.86,17.07L123.5,16.6L123"
    ".82,16.11L124.26,16.33L125.69,14.23L127.07,13.82L128.36,14.87L129.62,14.97L129.41,14.42L130."
    "62,12.54L132.58,12.11L131.82,11.27L132.36,11.13L135.3,12.25L136.49,11.86L136.95,12.35L135.96"
    ",13.32L135.5,15L140.22,17.71L141.27,16.39L141.69,12.41L142.52,10.67L143.92,14.55L144.56,14.1"
    "7L145.37,14.98L146.39,18.96L148.85,20.39L149.68,22.34L150.73,22.4L150.9,23.46L152.86,25.27L1"
    "53.57,28.11L152.89,31.64L150.33,35.67L150,37.43L146.32,39.04L144.88,38.42L145.03,37.9L143.61"
    ",38.81L140.64,38.02L139.57,36.14L138.12,35.61L138.21,34.38L136.83,35.26L137.89,33.64L137.81,"
    "32.9L135.99,34.89L135.21,34.48L134.27,32.62L131.33,31.5L126.15,32.22ZM81.79,-7.52L81.64,-6.4"
    "8L80.35,-5.97L79.7,-8.2L80.15,-9.82L81.79,-7.52ZM109.48,-18.2L108.66,-18.51L108.63,-19.37L11"
    "0.79,-20.08L110.34,-18.68L109.48,-18.2ZM80.26,-42.35L80.18,-42.92L80.87,-43.18L79.97,-44.92L"
    "82.46,-45.54L83.18,-47.33L85.16,-47L85.77,-48.46L87.75,-49.3L88.01,-48.6L90.28,-47.69L90.97,"
    "-46.89L90.59,-45.72L90.95,-45.29L95.31,-44.24L96.35,-42.73L100.85,-42.66L104.96,-41.6L109.24"
    ",-42.52L111.83,-43.74L111.35,-44.46L111.87,-45.1L113.46,-44.81L117.42,-46.67L119.66,-46.69L1"
    "18.06,-48.07L115.74,-47.73L115.49,-48.14L116.68,-49.89L117.88,-49.51L119.29,-50.14L120.74,-5"
    "1.96L120.18,-52.75L122.25,-53.43L125.95,-52.79L127.66,-49.76L129.4,-49.44L130.58,-48.73L130."
    "99,-47.79L135.03,-48.48L133.1,-45.14L131.03,-44.97L131.14,-42.93L130.63,-42.9L130.64,-42.4L1"
    "29.99,-42.99L128.05,-41.99L128.21,-41.47L126.87,-41.82L124.27,-39.93L121.05,-38.9L122.17,-40"
    ".42L121.64,-40.95L117.53,-38.74L119.7,-37.16L120.82,-37.87L122.36,-37.45L122.52,-36.93L121.1"
    ",-36.65L119.15,-34.91L120.23,-34.36L121.91,-31.69L121.89,-30.95L121.26,-30.68L122.09,-29.83L"
    "121.68,-28.23L121.13,-28.14L118.66,-24.55L115.89,-22.78L110.79,-21.4L110.44,-20.34L109.89,-2"
    "0.28L109.86,-21.4L107.04,-21.81L106.73,-22.79L105.33,-23.35L101.65,-22.32L101.8,-21.17L101.2"
    "7,-21.2L101.15,-21.85L100.42,-21.56L99.24,-22.12L99.53,-22.95L98.9,-23.14L98.66,-24.06L97.6,"
    "-23.9L97.72,-25.08L98.67,-25.92L98.68,-27.51L97.91,-28.34L96.25,-28.41L96.59,-28.83L96.12,-2"
    "9.45L94.57,-29.28L92.5,-27.9L90.02,-28.3L88.81,-27.3L88.73,-28.09L85.82,-28.2L78.74,-31.52L7"
    "8.46,-32.62L79.18,-32.48L79.21,-32.99L78.91,-34.32L77.84,-35.49L76.19,-35.9L74.98,-37.42L74."
    "86,-38.38L73.93,-38.51L73.68,-39.43L74.78,-40.37L76.53,-40.43L76.9,-41.07L80.26,-42.35ZM121."
    "78,-24.39L120.75,-21.97L120.11,-23.56L121.5,-25.3L121.78,-24.39ZM10.44,-46.89L12.15,-47.12L1"
    "3.81,-46.51L13.94,-45.59L12.33,-45.38L12.59,-44.09L15.14,-41.96L15.93,-41.96L15.89,-41.54L18"
    ".38,-40.36L18.29,-39.81L16.87,-40.44L16.45,-39.8L17.17,-39.42L17.05,-38.9L15.68,-37.91L16.11"
    ",-38.96L15.41,-40.05L11.19,-42.36L10.2,-43.92L8.89,-44.37L7.44,-43.69L6.84,-45.99L8.97,-46.0"
    "4L10.44,-46.89ZM14.76,-38.14L15.52,-38.23L15.1,-36.62L12.43,-37.61L12.57,-38.13L14.76,-38.14"
    "ZM8.71,-40.9L9.21,-41.21L9.81,-40.5L9.67,-39.18L8.81,-38.91L8.16,-40.95L8.71,-40.9ZM9.92,-54"
    ".98L8.53,-54.96L8.09,-56.54L10.58,-57.73L10.25,-56.89L10.91,-56.46L9.65,-55.47L9.92,-54.98ZM"
    "12.37,-56.11L12.69,-55.61L12.09,-54.8L11.04,-55.36L10.9,-55.78L12.37,-56.11ZM-6.2,-53.87L-7."
    "57,-54.06L-7.57,-55.13L-5.66,-54.55L-6.2,-53.87ZM-3.09,-53.4L-2.95,-53.98L-3.63,-54.62L-5.08"
    ",-55.06L-5.05,-55.78L-5.59,-55.31L-6.15,-56.79L-5.01,-58.63L-3.01,-58.63L-4.07,-57.55L-1.96,"
    "-57.68L-3.12,-55.97L-2.09,-55.91L0.47,-52.93L1.68,-52.74L1.05,-51.81L1.45,-51.29L0.55,-50.77"
    "L-5.78,-50.16L-3.41,-51.43L-5.27,-51.99L-4.22,-52.3L-4.77,-52.84L-4.58,-53.5L-3.09,-53.4ZM-1"
    "4.51,-66.46L-14.74,-65.81L-13.61,-65.13L-18.66,-63.5L-22.76,-63.96L-21.78,-64.4L-23.96,-64.8"
    "9L-22.23,-65.38L-24.33,-65.61L-23.65,-66.26L-22.13,-66.41L-20.58,-65.73L-19.06,-66.28L-14.51"
    ",-66.46ZM46.4,-41.86L47.82,-41.15L48.58,-41.81L50.39,-40.26L49.57,-40.18L48.88,-38.32L48.01,"
    "-38.79L48.06,-39.58L46.51,-38.77L46.48,-39.46L45.61,-39.9L45.89,-40.22L44.97,-41.25L46.5,-41"
    ".06L46.4,-41.86ZM39.96,-43.43L45.47,-42.5L46.64,-41.18L41.55,-41.54L41.45,-42.65L39.96,-43.4"
    "3ZM122.59,-9.98L122.95,-10.88L123.5,-10.94L123.34,-10.27L124.08,-11.23L123,-9.02L122.59,-9.9"
    "8ZM126.38,-8.41L126.54,-7.19L126.2,-6.27L125.83,-7.29L125.36,-6.79L125.4,-5.58L124.22,-6.16L"
    "124.24,-7.36L123.61,-7.83L121.92,-7.19L123.49,-8.69L123.84,-8.24L125.47,-8.99L125.41,-9.76L1"
    "26.22,-9.29L126.38,-8.41ZM122.34,-18.22L122.52,-17.09L121.66,-15.93L121.73,-14.33L123.95,-13"
    ".78L124.08,-12.54L122.93,-13.55L122.67,-13.19L122.03,-13.78L120.63,-13.86L120.99,-14.53L120."
    "56,-14.4L119.92,-15.41L120.72,-18.51L122.34,-18.22ZM125.5,-12.16L125.78,-11.05L125.01,-11.31"
    "L125.28,-10.36L124.8,-10.13L124.3,-11.5L124.88,-11.79L124.27,-12.56L125.5,-12.16ZM100.09,-6."
    "46L101.08,-6.2L101.15,-5.69L102.14,-6.22L102.96,-5.52L104.23,-1.29L103.52,-1.23L101.39,-2.76"
    "L100.09,-6.46ZM117.88,-4.14L115.87,-4.31L114.62,-1.43L110.51,-0.77L109.83,-1.34L109.66,-2.01"
    "L111.17,-1.85L111.37,-2.7L113,-3.1L114.2,-4.53L114.66,-4.01L115.35,-4.32L115.45,-5.45L116.73"
    ",-6.92L119.18,-5.41L117.88,-4.14ZM13.81,-46.51L16.56,-46.5L15.33,-45.45L13.72,-45.5L13.81,-4"
    "6.51ZM28.59,-69.06L28.45,-68.36L29.98,-67.7L29.05,-66.94L30.22,-65.81L29.54,-64.95L30.44,-64"
    ".2L30.04,-63.55L31.52,-62.87L31.14,-62.36L28.07,-60.5L22.87,-59.85L21.32,-60.72L21.54,-61.71"
    "L21.06,-62.61L21.54,-63.19L25.4,-65.11L23.57,-66.4L23.54,-67.94L20.65,-69.11L24.74,-68.65L26"
    ".18,-69.83L27.73,-70.16L29.02,-69.77L28.59,-69.06ZM22.56,-49.09L21.87,-48.32L20.8,-48.62L17."
    "86,-47.76L16.88,-48.47L18.55,-49.5L22.56,-49.09ZM15.02,-51.11L18.85,-49.5L16.96,-48.6L15.25,"
    "-49.04L14.34,-48.56L12.52,-49.55L12.24,-50.27L15.02,-51.11ZM36.43,-14.42L36.85,-16.96L38.41,"
    "-18L39.27,-15.92L43.08,-12.7L42.35,-12.54L40.03,-14.52L37.91,-14.96L37.59,-14.21L36.43,-14.4"
    "2ZM141.88,-39.18L140.96,-38.17L140.25,-35.14L137.22,-34.61L135.79,-33.46L135.12,-33.85L135.0"
    "8,-34.6L130.99,-33.89L132,-33.15L131.33,-31.45L130.69,-31.03L130.2,-31.42L130.45,-32.32L129."
    "41,-33.3L132.62,-35.43L135.68,-35.53L136.72,-37.3L137.39,-36.83L139.43,-38.22L140.31,-41.2L1"
    "41.37,-41.38L141.88,-39.18ZM144.61,-43.96L145.32,-44.38L145.54,-43.26L144.06,-42.99L143.18,-"
    "42L141.61,-42.68L141.07,-41.58L139.96,-41.57L139.82,-42.56L140.31,-43.33L141.38,-43.39L141.9"
    "7,-45.55L144.61,-43.96ZM132.37,-33.46L133.9,-34.36L134.77,-33.81L134.2,-33.2L133.28,-33.29L1"
    "33.01,-32.7L132.37,-33.46ZM-58.17,20.18L-57.94,22.09L-55.8,22.36L-55.4,23.96L-54.29,24.02L-5"
    "4.79,26.62L-55.7,27.39L-58.62,27.12L-57.78,25.16L-60.85,23.88L-62.69,22.25L-61.79,19.63L-59."
    "12,19.36L-58.17,20.18ZM52,-19L53.11,-16.65L52.39,-16.38L52.17,-15.6L44.99,-12.7L43.48,-12.64"
    "L42.6,-15.21L43.38,-17.58L47,-16.95L49.12,-18.62L52,-19ZM34.96,-29.36L36.07,-29.2L37.5,-30L3"
    "8,-30.51L37,-31.51L39.2,-32.16L41.89,-31.19L44.71,-29.18L47.46,-29L50.15,-26.69L50.24,-25.61"
    "L51.39,-24.63L52,-23L55.21,-22.71L55.67,-22L55,-20L49.12,-18.62L47,-16.95L43.38,-17.58L42.78"
    ",-16.35L40.94,-19.49L39.14,-21.29L38.49,-23.69L37.48,-24.29L35.13,-28.06L34.63,-28.06L34.96,"
    "-29.36ZM-2.17,-35.17L-1.31,-32.26L-3.65,-31.64L-3.69,-30.9L-5.24,-30L-8.67,-28.84L-8.79,-27."
    "12L-11.39,-26.88L-12.5,-24.77L-13.89,-23.69L-14.75,-21.5L-17.02,-21.42L-14.44,-26.25L-9.56,-"
    "29.93L-9.81,-31.18L-8.66,-33.24L-6.91,-34.11L-5.93,-35.76L-2.17,-35.17ZM36.87,-22L25,-22L24."
    "7,-30.04L25.16,-31.57L28.91,-30.87L30.98,-31.56L31.96,-30.93L34.27,-31.22L34.92,-29.5L34.15,"
    "-27.82L32.32,-29.76L35.69,-23.93L35.53,-23.1L36.87,-22ZM25,-22L25,-20L23.85,-20L23.84,-19.58"
    "L15.86,-23.41L14.14,-22.49L10.77,-24.56L10.3,-24.38L9.32,-26.09L9.95,-31.38L11.43,-32.37L11."
    "49,-33.14L15.25,-32.27L15.71,-31.38L19.09,-30.27L20.05,-30.99L19.82,-31.75L20.85,-32.71L24.9"
    "2,-31.9L25,-22ZM47.79,-8L44.96,-5L43.66,-4.96L41.86,-3.92L40.77,-4.26L39.56,-3.42L36.16,-4.4"
    "5L34.71,-6.59L32.95,-7.78L33.83,-8.38L34.26,-10.63L35.86,-12.58L36.43,-14.42L37.59,-14.21L37"
    ".91,-14.96L40.03,-14.52L41.6,-13.45L42.35,-12.54L41.76,-11.05L42.78,-10.93L42.56,-10.57L43.6"
    "8,-9.18L47.79,-8ZM42.35,-12.54L43.32,-12.39L42.78,-10.93L41.76,-11.05L42.35,-12.54ZM48.95,-1"
    "1.41L48.94,-9.45L47.79,-8L43.68,-9.18L42.56,-10.57L43.15,-11.46L44.12,-10.45L48.95,-11.41ZM3"
    "3.9,0.95L29.58,1.34L29.88,-0.6L31.17,-2.2L30.77,-2.34L31.25,-3.78L33.39,-3.79L34.01,-4.25L34"
    ".48,-3.56L35.04,-1.91L33.89,-0.11L33.9,0.95ZM30.42,1.13L30.76,2.29L29.02,2.84L29.29,1.62L30."
    "42,1.13ZM18.56,-42.65L16.46,-44.04L15.75,-44.82L15.96,-45.23L19.37,-44.86L19.45,-43.57L18.56"
    ",-42.65ZM22.38,-42.32L22.95,-41.34L20.61,-41.09L20.76,-42.05L22.38,-42.32ZM18.83,-45.91L20.2"
    "2,-46.13L21.56,-44.77L22.71,-44.58L22.41,-44.01L22.99,-43.21L22.55,-42.46L21.58,-42.25L21.78"
    ",-42.68L20.81,-43.27L20.26,-42.81L19.22,-43.52L19.6,-44.04L18.83,-45.91ZM20.07,-42.59L19.37,"
    "-41.88L18.45,-42.48L19.22,-43.52L20.34,-42.9L20.07,-42.59ZM20.59,-41.86L20.07,-42.59L20.64,-"
    "43.22L21.78,-42.68L20.59,-41.86ZM30.83,-3.51L29.72,-4.6L27.98,-4.41L23.89,-8.62L24.54,-8.92L"
    "25.07,-10.27L25.79,-10.41L26.75,-9.47L28.97,-9.4L30,-10.29L31.35,-9.81L32.4,-11.08L32.07,-11"
    ".97L33.21,-12.18L33.97,-8.68L32.95,-7.78L34.08,-7.23L35.3,-5.51L33.39,-3.79L30.83,-3.51Z"
)


# IATA -> (lat, lon) for every large airport plus the outstations the FIS
# network actually reaches (OurAirports, public domain — the same source
# tools/load_airports.py uses for the ICAO-keyed `airports` table, which has
# no IATA column to join on). Generous on purpose: a new LH destination gets
# a marker without a code change. Anything still unknown is reported by
# /api/book/map as `unplaced` rather than silently dropped from the map.
_AIRPORT_LL = {
    'AAC': (31.055, 33.828), 'AAE': (36.827, 7.813), 'AAL': (57.095, 9.85),
    'AAN': (24.262, 55.609), 'AAR': (56.303, 10.618), 'ABA': (53.74, 91.385),
    'ABB': (6.204, 6.665), 'ABD': (30.368, 48.23), 'ABJ': (5.261, -3.926),
    'ABQ': (35.04, -106.609), 'ABV': (9.007, 7.263), 'ABZ': (57.202, -2.198),
    'ACA': (16.757, -99.753), 'ACC': (5.605, -0.167), 'ACE': (28.945, -13.605),
    'ADA': (36.982, 35.28), 'ADB': (38.292, 27.157), 'ADD': (8.978, 38.799),
    'ADE': (12.83, 45.03), 'ADJ': (31.973, 35.992), 'ADL': (-34.948, 138.533),
    'ADZ': (12.584, -81.711), 'AEP': (-34.559, -58.416), 'AER': (43.45, 39.957),
    'AES': (62.56, 6.111), 'AEY': (65.657, -18.072), 'AGA': (30.322, -9.412),
    'AGP': (36.675, -4.499), 'AGT': (-25.457, -54.84), 'AGU': (21.7, -102.318),
    'AHB': (18.24, 42.657), 'AJF': (29.783, 40.101), 'AKL': (-37.012, 174.786),
    'AKX': (50.248, 57.204), 'ALA': (43.354, 77.043), 'ALB': (42.748, -73.802),
    'ALC': (38.282, -0.558), 'ALG': (36.694, 3.215), 'ALP': (36.181, 37.227),
    'AMD': (23.077, 72.635), 'AMM': (31.723, 35.993), 'AMQ': (-3.71, 128.089),
    'AMS': (52.309, 4.764), 'ANC': (61.179, -149.993), 'ANF': (-23.445, -70.445),
    'ANU': (17.137, -61.793), 'AOE': (39.812, 30.519), 'AOJ': (40.734, 140.689),
    'APL': (-15.106, 39.282), 'APW': (-13.83, -172.008), 'AQI': (28.336, 46.127),
    'AQJ': (29.612, 35.018), 'AQP': (-16.341, -71.569), 'ARN': (59.648, 17.929),
    'ASB': (37.987, 58.361), 'ASF': (46.283, 48.011), 'ASK': (6.903, -5.366),
    'ASR': (38.77, 35.495), 'ASU': (-25.24, -57.519), 'ASW': (23.961, 32.82),
    'ATH': (37.936, 23.945), 'ATL': (33.637, -84.428), 'ATQ': (31.71, 74.797),
    'ATZ': (27.046, 31.013), 'AUA': (12.501, -70.014), 'AUH': (24.441, 54.649),
    'AUS': (30.198, -97.662), 'AVV': (-38.04, 144.467), 'AWA': (7.101, 38.396),
    'AWZ': (31.336, 48.764), 'AYT': (36.899, 30.801), 'AZI': (24.427, 54.46),
    'BAH': (26.267, 50.638), 'BAQ': (10.89, -74.781), 'BAV': (40.56, 109.997),
    'BAX': (53.361, 83.54), 'BBI': (20.251, 85.815), 'BBK': (-17.832, 25.166),
    'BBU': (44.503, 26.103), 'BCD': (10.776, 123.019), 'BCM': (46.522, 26.91),
    'BCN': (41.297, 2.078), 'BCU': (10.483, 9.744), 'BDA': (32.364, -64.678),
    'BDJ': (-3.44, 114.761), 'BDL': (41.939, -72.688), 'BDQ': (22.336, 73.226),
    'BDS': (40.658, 17.947), 'BEG': (44.818, 20.309), 'BEL': (-1.379, -48.476),
    'BEM': (32.402, -6.316), 'BEN': (32.097, 20.27), 'BER': (52.362, 13.502),
    'BES': (48.448, -4.419), 'BEW': (-19.796, 34.908), 'BEY': (33.82, 35.487),
    'BFN': (-29.093, 26.302), 'BFS': (54.658, -6.216), 'BGF': (4.398, 18.519),
    'BGI': (13.075, -59.491), 'BGO': (60.293, 5.218), 'BGW': (33.263, 44.235),
    'BGY': (45.669, 9.709), 'BHK': (39.775, 64.482), 'BHM': (33.563, -86.751),
    'BHO': (23.288, 77.337), 'BHX': (52.454, -1.748), 'BIA': (42.553, 9.484),
    'BIO': (43.301, -2.911), 'BJA': (36.713, 5.07), 'BJL': (13.338, -16.652),
    'BJM': (-3.324, 29.319), 'BJV': (37.249, 27.664), 'BJX': (20.993, -101.48),
    'BKI': (5.933, 116.049), 'BKK': (13.681, 100.747), 'BKO': (12.534, -7.95),
    'BLA': (10.111, -64.692), 'BLJ': (35.752, 6.309), 'BLL': (55.74, 9.157),
    'BLQ': (44.535, 11.289), 'BLR': (13.198, 77.706), 'BLZ': (-15.677, 34.972),
    'BME': (-17.949, 122.228), 'BNA': (36.124, -86.678), 'BND': (27.218, 56.378),
    'BNE': (-27.384, 153.117), 'BNX': (44.941, 17.298), 'BOD': (44.829, -0.715),
    'BOG': (4.702, -74.147), 'BOI': (43.564, -116.223), 'BOJ': (42.57, 27.515),
    'BOM': (19.089, 72.868), 'BON': (12.131, -68.269), 'BOO': (67.269, 14.365),
    'BOS': (42.362, -71.008), 'BOY': (11.16, -4.331), 'BPN': (-1.268, 116.895),
    'BPS': (-16.438, -39.081), 'BQT': (52.108, 23.897), 'BRC': (-41.151, -71.158),
    'BRE': (53.047, 8.789), 'BRI': (41.139, 16.761), 'BRM': (10.043, -69.359),
    'BRS': (51.382, -2.716), 'BRU': (50.901, 4.484), 'BSA': (11.275, 49.139),
    'BSB': (-15.869, -47.921), 'BSG': (1.905, 9.806), 'BSK': (34.793, 5.739),
    'BSL': (47.601, 7.521), 'BSR': (30.549, 47.662), 'BSZ': (43.061, 74.478),
    'BTH': (1.121, 104.119), 'BTJ': (5.525, 95.42), 'BTS': (48.17, 17.213),
    'BUD': (47.43, 19.262), 'BUF': (42.94, -78.732), 'BUQ': (-20.016, 28.623),
    'BUR': (34.203, -118.358), 'BUS': (41.609, 41.6), 'BVA': (49.454, 2.113),
    'BVB': (2.846, -60.691), 'BVC': (16.136, -22.889), 'BWA': (27.505, 83.41),
    'BWI': (39.175, -76.668), 'BWN': (4.944, 114.928), 'BXY': (45.622, 63.211),
    'BZE': (17.54, -88.304), 'BZV': (-4.252, 15.253), 'CAG': (39.251, 9.054),
    'CAI': (30.112, 31.397), 'CAN': (23.392, 113.299), 'CAP': (19.726, -72.201),
    'CAY': (4.82, -52.361), 'CBB': (-17.421, -66.177), 'CCJ': (11.136, 75.955),
    'CCK': (-12.192, 96.834), 'CCP': (-36.772, -73.063), 'CCS': (10.602, -66.991),
    'CCU': (22.654, 88.448), 'CDG': (49.009, 2.554), 'CEB': (10.309, 123.98),
    'CEI': (19.952, 99.883), 'CEK': (55.303, 61.505), 'CFE': (45.787, 3.169),
    'CFK': (36.217, 1.341), 'CFU': (39.601, 19.912), 'CGB': (-15.653, -56.117),
    'CGH': (-23.628, -46.655), 'CGK': (-6.126, 106.656), 'CGN': (50.866, 7.143),
    'CGO': (34.526, 113.849), 'CGP': (22.25, 91.813), 'CGQ': (43.996, 125.685),
    'CGY': (8.612, 124.456), 'CHC': (-43.489, 172.532), 'CHQ': (35.531, 24.151),
    'CHS': (32.896, -80.038), 'CIA': (41.799, 12.595), 'CIT': (42.365, 69.476),
    'CIX': (-6.789, -79.828), 'CJB': (11.03, 77.043), 'CJJ': (36.716, 127.5),
    'CJS': (31.637, -106.429), 'CJU': (33.512, 126.493), 'CKG': (29.712, 106.652),
    'CKY': (9.577, -13.612), 'CLE': (41.412, -81.85), 'CLJ': (46.786, 23.686),
    'CLO': (3.543, -76.382), 'CLT': (35.214, -80.943), 'CMB': (7.181, 79.884),
    'CMH': (39.998, -82.892), 'CMN': (33.367, -7.59), 'CMW': (21.42, -77.848),
    'CND': (44.362, 28.488), 'CNF': (-19.636, -43.967), 'CNN': (11.916, 75.545),
    'CNS': (-16.879, 145.749), 'CNX': (18.767, 98.963), 'COK': (10.151, 76.401),
    'COO': (6.357, 2.384), 'COR': (-31.312, -64.208), 'COS': (38.806, -104.701),
    'COV': (36.891, 35.071), 'CPH': (55.618, 12.656), 'CPT': (-33.974, 18.604),
    'CRA': (44.318, 23.889), 'CRD': (-45.787, -67.463), 'CRK': (15.186, 120.56),
    'CRL': (50.462, 4.46), 'CRZ': (38.931, 63.564), 'CSX': (28.189, 113.22),
    'CTA': (37.467, 15.066), 'CTG': (10.442, -75.513), 'CTS': (42.775, 141.69),
    'CTU': (30.558, 103.946), 'CUL': (24.765, -107.475), 'CUN': (21.041, -86.873),
    'CUR': (12.189, -68.96), 'CUU': (28.703, -105.964), 'CUZ': (-13.536, -71.939),
    'CVG': (39.049, -84.668), 'CWB': (-25.529, -49.176), 'CWL': (51.397, -3.343),
    'CXI': (1.986, -157.35), 'CXR': (11.998, 109.219), 'CZL': (36.276, 6.62),
    'CZM': (20.515, -86.929), 'DAC': (23.843, 90.398), 'DAD': (16.044, 108.199),
    'DAL': (32.845, -96.848), 'DAM': (33.411, 36.516), 'DAR': (-6.873, 39.207),
    'DAT': (40.061, 113.481), 'DBB': (30.924, 28.462), 'DBV': (42.562, 18.266),
    'DCA': (38.852, -77.038), 'DEB': (47.489, 21.616), 'DEL': (28.556, 77.095),
    'DEN': (39.86, -104.674), 'DFW': (32.897, -97.038), 'DHA': (26.265, 50.152),
    'DIA': (25.259, 51.566), 'DIL': (-8.547, 125.525), 'DIR': (9.624, 41.855),
    'DJE': (33.874, 10.777), 'DJG': (24.285, 9.464), 'DJJ': (-2.58, 140.52),
    'DKR': (14.742, -17.479), 'DLA': (4.006, 9.719), 'DLC': (38.966, 121.538),
    'DLM': (36.713, 28.793), 'DMB': (42.854, 71.304), 'DME': (55.409, 37.906),
    'DMK': (13.913, 100.607), 'DMM': (26.469, 49.798), 'DNA': (26.352, 127.769),
    'DNH': (40.162, 94.813), 'DOH': (25.273, 51.608), 'DPS': (-8.748, 115.167),
    'DQM': (19.502, 57.634), 'DRP': (13.112, 123.677), 'DRS': (51.134, 13.768),
    'DRW': (-12.415, 130.882), 'DSM': (41.534, -93.657), 'DSN': (39.494, 109.86),
    'DSS': (14.671, -17.073), 'DSY': (10.914, 103.227), 'DTM': (51.518, 7.612),
    'DTW': (42.214, -83.354), 'DUB': (53.429, -6.262), 'DUR': (-29.614, 31.12),
    'DUS': (51.29, 6.767), 'DVO': (7.126, 125.646), 'DWC': (24.896, 55.162),
    'DXB': (25.25, 55.371), 'DXN': (28.18, 77.612), 'DYG': (29.105, 110.443),
    'DYU': (38.544, 68.823), 'DZA': (-12.809, 45.282), 'DZN': (47.709, 67.738),
    'EBB': (0.042, 32.444), 'EBL': (36.236, 43.947), 'ECN': (35.153, 33.507),
    'EDI': (55.95, -3.372), 'EDL': (0.404, 35.239), 'EDO': (39.553, 27.01),
    'EES': (23.98, 35.46), 'EHU': (30.341, 115.039), 'EIN': (51.45, 5.375),
    'EIS': (18.445, -64.542), 'ELP': (31.81, -106.376), 'ELQ': (26.303, 43.774),
    'ELS': (-33.036, 27.826), 'EMA': (52.831, -1.328), 'ENO': (-27.228, -55.838),
    'ENU': (6.474, 7.56), 'ERF': (50.978, 10.961), 'ESB': (40.128, 32.995),
    'ESM': (0.979, -79.627), 'ETM': (29.727, 35.014), 'EUN': (27.142, -13.225),
    'EVE': (68.491, 16.678), 'EVN': (40.149, 44.398), 'EWR': (40.689, -74.171),
    'EZE': (-34.822, -58.536), 'FAE': (62.063, -7.276), 'FAO': (37.016, -7.971),
    'FAT': (36.776, -119.718), 'FBM': (-11.591, 27.531), 'FCO': (41.805, 12.252),
    'FDF': (14.591, -61.003), 'FDH': (47.671, 9.511), 'FEZ': (33.927, -4.978),
    'FIH': (-4.386, 15.445), 'FJR': (25.108, 56.328), 'FKB': (48.779, 8.081),
    'FKI': (0.482, 25.338), 'FLL': (26.073, -80.153), 'FLN': (-27.67, -48.553),
    'FLR': (43.809, 11.203), 'FMM': (47.988, 10.238), 'FMO': (52.134, 7.688),
    'FNA': (8.616, -13.195), 'FNC': (32.698, -16.775), 'FNJ': (39.224, 125.67),
    'FOC': (25.929, 119.673), 'FOR': (-3.776, -38.532), 'FPO': (26.558, -78.696),
    'FRA': (50.027, 8.558), 'FRW': (-21.159, 27.469), 'FSC': (41.502, 9.097),
    'FSZ': (34.795, 138.191), 'FUE': (28.453, -13.864), 'FUK': (33.586, 130.451),
    'GAN': (-0.693, 73.153), 'GAU': (26.107, 91.585), 'GBE': (-24.555, 25.918),
    'GCM': (19.293, -81.358), 'GDL': (20.523, -103.31), 'GDN': (54.378, 18.466),
    'GEG': (47.62, -117.534), 'GEO': (6.499, -58.254), 'GES': (6.057, 125.096),
    'GHV': (45.706, 25.523), 'GIB': (36.152, -5.35), 'GIG': (-22.81, -43.251),
    'GJL': (36.794, 5.874), 'GLA': (55.872, -4.433), 'GMP': (37.558, 126.791),
    'GND': (12.004, -61.785), 'GNJ': (40.739, 46.32), 'GNY': (37.446, 38.896),
    'GOA': (44.412, 8.841), 'GOH': (64.191, -51.679), 'GOI': (15.38, 73.833),
    'GOJ': (56.227, 43.785), 'GOM': (-1.667, 29.238), 'GOT': (57.663, 12.28),
    'GOU': (9.335, 13.372), 'GOX': (15.744, 73.861), 'GRJ': (-34.006, 22.379),
    'GRO': (41.905, 2.762), 'GRQ': (53.119, 6.578), 'GRR': (42.881, -85.523),
    'GRU': (-23.431, -46.47), 'GRV': (43.388, 45.7), 'GRZ': (46.991, 15.44),
    'GSM': (26.755, 55.902), 'GSO': (36.099, -79.937), 'GSV': (51.713, 46.171),
    'GUA': (14.583, -90.528), 'GUM': (13.485, 144.797), 'GUW': (47.121, 51.82),
    'GVA': (46.238, 6.109), 'GWD': (25.297, 62.499), 'GXF': (15.966, 48.788),
    'GYD': (40.473, 50.051), 'GYE': (-2.157, -79.884), 'GYN': (-16.632, -49.221),
    'GZT': (36.947, 37.479), 'HAH': (-11.534, 43.272), 'HAJ': (52.461, 9.685),
    'HAK': (19.935, 110.459), 'HAM': (53.63, 9.988), 'HAN': (21.221, 105.807),
    'HAQ': (6.743, 73.167), 'HAS': (27.438, 41.686), 'HAV': (22.989, -82.409),
    'HBA': (-42.837, 147.513), 'HBE': (30.932, 29.696), 'HDY': (6.933, 100.393),
    'HEA': (34.21, 62.228), 'HEL': (60.318, 24.963), 'HER': (35.34, 25.18),
    'HET': (40.85, 111.825), 'HFE': (31.988, 116.977), 'HGA': (9.514, 44.083),
    'HGH': (30.236, 120.429), 'HHN': (49.946, 7.262), 'HIA': (33.793, 119.127),
    'HIJ': (34.436, 132.919), 'HIR': (-9.428, 160.055), 'HKD': (41.77, 140.822),
    'HKG': (22.312, 113.915), 'HKT': (8.113, 98.317), 'HLA': (-25.939, 27.927),
    'HLD': (49.209, 119.822), 'HLP': (-6.267, 106.89), 'HMB': (26.343, 31.743),
    'HMO': (29.093, -111.053), 'HND': (35.55, 139.787), 'HNL': (21.318, -157.926),
    'HOF': (25.285, 49.485), 'HOG': (20.785, -76.316), 'HOU': (29.645, -95.277),
    'HPH': (20.817, 106.724), 'HRB': (45.623, 126.25), 'HRE': (-17.932, 31.093),
    'HRG': (27.177, 33.797), 'HSA': (43.311, 68.55), 'HSG': (33.15, 130.302),
    'HSN': (29.934, 122.362), 'HSR': (22.379, 71.039), 'HSS': (29.186, 75.741),
    'HTA': (52.025, 113.306), 'HUN': (24.023, 121.618), 'HUX': (15.775, -96.26),
    'HWR': (30.749, 75.63), 'HYD': (17.231, 78.43), 'IAD': (38.944, -77.456),
    'IAH': (29.984, -95.341), 'IAR': (57.561, 40.157), 'IAS': (47.18, 27.621),
    'IBR': (36.181, 140.414), 'IBZ': (38.873, 1.373), 'ICN': (37.469, 126.451),
    'IDR': (22.721, 75.801), 'IFN': (32.755, 51.884), 'IGU': (-25.594, -54.489),
    'IKA': (35.416, 51.152), 'IKT': (52.267, 104.396), 'IKU': (42.586, 76.701),
    'ILO': (10.833, 122.493), 'ILR': (8.44, 4.494), 'IMF': (24.76, 93.897),
    'INC': (38.323, 106.393), 'IND': (39.717, -86.294), 'INI': (43.337, 21.856),
    'INN': (47.26, 11.344), 'IOM': (54.083, -4.624), 'IPC': (-27.165, -109.421),
    'IPH': (4.567, 101.092), 'IQQ': (-20.536, -70.181), 'IQT': (-3.785, -73.309),
    'ISB': (33.549, 72.826), 'ISK': (20.119, 73.913), 'ISL': (40.972, 28.824),
    'IST': (41.275, 28.732), 'ITM': (34.781, 135.441), 'IVL': (68.607, 27.405),
    'IXB': (26.681, 88.329), 'IXC': (30.674, 76.788), 'IXE': (12.955, 74.887),
    'IXZ': (11.64, 92.729), 'JAF': (9.792, 80.07), 'JAI': (26.824, 75.812),
    'JAX': (30.492, -81.688), 'JCL': (48.948, 14.428), 'JED': (21.68, 39.157),
    'JFK': (40.639, -73.779), 'JGN': (39.859, 98.339), 'JHB': (1.641, 103.67),
    'JHG': (21.975, 100.762), 'JIB': (11.547, 43.16), 'JIJ': (9.332, 42.912),
    'JJN': (24.796, 118.589), 'JNB': (-26.14, 28.247), 'JPA': (-7.149, -34.951),
    'JRO': (-3.427, 37.074), 'JTR': (36.4, 25.479), 'JUB': (4.872, 31.601),
    'JUJ': (-24.393, -65.098), 'JUL': (-15.468, -70.157), 'KAD': (10.696, 7.32),
    'KAN': (12.046, 8.524), 'KBL': (34.566, 69.212), 'KBV': (8.096, 98.989),
    'KCH': (1.487, 110.353), 'KCZ': (33.545, 133.67), 'KDH': (31.506, 65.848),
    'KDU': (35.339, 75.539), 'KEF': (63.985, -22.606), 'KEJ': (55.27, 86.107),
    'KER': (30.271, 56.95), 'KGD': (54.892, 20.599), 'KGF': (49.671, 73.334),
    'KGL': (-1.969, 30.14), 'KGS': (36.795, 27.091), 'KHG': (39.542, 76.02),
    'KHH': (22.577, 120.35), 'KHI': (24.907, 67.161), 'KHN': (28.865, 115.903),
    'KIH': (26.525, 53.98), 'KIJ': (37.954, 139.112), 'KIK': (35.47, 44.349),
    'KIM': (-28.805, 24.765), 'KIN': (17.936, -76.787), 'KIS': (-0.086, 34.729),
    'KIX': (34.427, 135.244), 'KJA': (56.176, 92.486), 'KKJ': (33.846, 131.035),
    'KLO': (11.679, 122.376), 'KLU': (46.643, 14.338), 'KLV': (50.203, 12.915),
    'KMG': (25.11, 102.937), 'KMI': (31.877, 131.449), 'KMJ': (32.837, 130.855),
    'KMQ': (36.393, 136.407), 'KMS': (6.715, -1.591), 'KNO': (3.638, 98.871),
    'KOA': (19.739, -156.046), 'KOJ': (31.803, 130.719), 'KOS': (10.571, 103.632),
    'KOV': (53.329, 69.595), 'KQT': (37.866, 68.864), 'KRK': (50.078, 19.785),
    'KRN': (67.822, 20.337), 'KRR': (45.034, 39.174), 'KRS': (58.204, 8.085),
    'KRT': (15.589, 32.553), 'KSA': (5.357, 162.958), 'KSF': (51.418, 9.392),
    'KSN': (53.207, 63.55), 'KTI': (11.36, 104.921), 'KTM': (27.697, 85.359),
    'KTT': (67.701, 24.847), 'KTW': (50.476, 19.081), 'KUF': (53.505, 50.164),
    'KUL': (2.746, 101.71), 'KUN': (54.964, 24.086), 'KUO': (63.007, 27.798),
    'KUT': (42.177, 42.485), 'KVA': (40.913, 24.619), 'KWE': (26.542, 106.804),
    'KWI': (29.224, 47.97), 'KWL': (25.22, 110.04), 'KYA': (37.979, 32.562),
    'KZN': (55.606, 49.279), 'KZO': (44.707, 65.592), 'LAD': (-8.858, 13.231),
    'LAE': (-6.568, 146.727), 'LAO': (18.175, 120.531), 'LAQ': (32.789, 21.955),
    'LAS': (36.083, -115.152), 'LAX': (33.943, -118.408), 'LBA': (53.866, -1.661),
    'LBD': (40.215, 69.695), 'LBG': (48.962, 2.437), 'LBV': (0.459, 9.412),
    'LCA': (34.875, 33.625), 'LCJ': (51.722, 19.398), 'LED': (59.8, 30.263),
    'LEJ': (51.421, 12.233), 'LFW': (6.166, 1.255), 'LGA': (40.777, -73.873),
    'LGB': (33.817, -118.15), 'LGK': (6.33, 99.729), 'LGW': (51.149, -0.186),
    'LHE': (31.522, 74.404), 'LHR': (51.471, -0.46), 'LHW': (36.515, 103.62),
    'LIH': (21.974, -159.337), 'LIL': (50.567, 3.102), 'LIM': (-12.022, -77.114),
    'LIN': (45.445, 9.277), 'LIR': (10.593, -85.544), 'LIS': (38.781, -9.136),
    'LJG': (26.677, 100.245), 'LJU': (46.224, 14.458), 'LKO': (26.761, 80.889),
    'LLA': (65.544, 22.122), 'LLW': (-13.789, 33.781), 'LNZ': (48.235, 14.188),
    'LOP': (-8.76, 116.278), 'LOS': (6.577, 3.321), 'LPA': (27.932, -15.387),
    'LPB': (-16.51, -68.189), 'LPI': (58.405, 15.684), 'LPL': (53.335, -2.85),
    'LPP': (61.045, 28.145), 'LPQ': (19.904, 102.167), 'LPX': (56.518, 21.097),
    'LRL': (9.767, 1.091), 'LRM': (18.452, -68.911), 'LTH': (10.773, 107.041),
    'LTN': (51.875, -0.368), 'LTO': (25.99, -111.348), 'LUN': (-15.331, 28.453),
    'LUX': (49.627, 6.212), 'LUZ': (51.24, 22.713), 'LVI': (-17.822, 25.82),
    'LWN': (40.75, 43.859), 'LWO': (49.812, 23.956), 'LXA': (29.298, 90.912),
    'LXR': (25.671, 32.706), 'LYA': (34.741, 112.388), 'LYG': (34.414, 119.179),
    'LYP': (31.365, 72.995), 'LYS': (45.726, 5.09), 'MAA': (12.99, 80.169),
    'MAD': (40.493, -3.572), 'MAH': (39.863, 4.219), 'MAJ': (7.065, 171.272),
    'MAN': (53.349, -2.28), 'MAO': (-3.039, -60.05), 'MAR': (10.558, -71.729),
    'MBA': (-4.035, 39.594), 'MBJ': (18.503, -77.913), 'MCI': (39.302, -94.714),
    'MCO': (28.429, -81.309), 'MCT': (23.6, 58.285), 'MCX': (42.817, 47.652),
    'MCY': (-26.593, 153.083), 'MCZ': (-9.513, -35.792), 'MDC': (1.549, 124.926),
    'MDE': (6.165, -75.423), 'MDL': (21.702, 95.978), 'MDW': (41.786, -87.752),
    'MDZ': (-32.832, -68.793), 'MED': (24.553, 39.705), 'MEL': (-37.671, 144.838),
    'MEM': (35.044, -89.976), 'MEX': (19.436, -99.07), 'MFM': (22.15, 113.592),
    'MFU': (-13.259, 31.937), 'MGA': (12.142, -86.168), 'MGQ': (2.014, 45.305),
    'MHD': (36.235, 59.643), 'MIA': (25.796, -80.29), 'MID': (20.93, -89.645),
    'MIU': (11.854, 13.081), 'MJI': (32.892, 13.288), 'MJN': (-15.667, 46.351),
    'MKE': (42.947, -87.897), 'MLA': (35.846, 14.492), 'MLE': (4.192, 73.529),
    'MLM': (19.85, -101.025), 'MMK': (68.782, 32.751), 'MMX': (55.536, 13.376),
    'MNI': (16.792, -62.193), 'MNL': (14.509, 121.02), 'MPL': (43.576, 3.963),
    'MPM': (-25.921, 32.573), 'MPN': (-51.823, -58.446), 'MQF': (53.392, 58.755),
    'MQP': (-25.383, 31.105), 'MRS': (43.438, 5.213), 'MRU': (-20.43, 57.684),
    'MRV': (44.225, 43.082), 'MSP': (44.88, -93.222), 'MSQ': (53.888, 28.04),
    'MST': (50.911, 5.769), 'MSU': (-29.456, 27.554), 'MSY': (29.993, -90.265),
    'MTY': (25.779, -100.107), 'MUB': (-19.97, 23.431), 'MUC': (48.354, 11.786),
    'MUH': (31.324, 27.222), 'MUX': (30.203, 71.419), 'MVD': (-34.836, -56.026),
    'MWX': (34.991, 126.383), 'MWZ': (-2.447, 32.936), 'MXP': (45.631, 8.728),
    'MYJ': (33.827, 132.7), 'MYR': (33.68, -78.928), 'MZG': (23.569, 119.628),
    'MZR': (36.704, 67.21), 'MZT': (23.163, -106.265), 'NAG': (21.092, 79.047),
    'NAJ': (39.189, 45.458), 'NAN': (-17.762, 177.438), 'NAP': (40.886, 14.291),
    'NAS': (25.039, -77.466), 'NAT': (-5.77, -35.367), 'NAV': (38.772, 34.535),
    'NBJ': (-9.051, 13.499), 'NBO': (-1.319, 36.928), 'NCE': (43.658, 7.216),
    'NCL': (55.038, -1.69), 'NCU': (42.488, 59.623), 'NDB': (20.932, -17.03),
    'NDG': (47.23, 123.914), 'NDJ': (12.134, 15.034), 'NDR': (34.989, -3.028),
    'NGB': (29.827, 121.462), 'NGO': (34.858, 136.805), 'NGS': (32.917, 129.914),
    'NIM': (13.482, 2.184), 'NJC': (60.949, 76.484), 'NJF': (31.991, 44.405),
    'NKC': (18.31, -15.97), 'NKG': (31.735, 118.866), 'NLA': (-12.965, 28.516),
    'NLU': (19.744, -99.015), 'NMA': (40.985, 71.558), 'NMI': (18.985, 73.065),
    'NNG': (22.598, 108.182), 'NOC': (53.91, -8.817), 'NOS': (-13.312, 48.315),
    'NOU': (-22.015, 166.213), 'NQN': (-38.949, -68.156), 'NQZ': (51.027, 71.467),
    'NRN': (51.601, 6.141), 'NRT': (35.769, 140.389), 'NSI': (3.723, 11.553),
    'NSK': (69.308, 87.326), 'NTE': (47.153, -1.611), 'NTL': (-32.796, 151.835),
    'NUE': (49.499, 11.078), 'NUM': (27.924, 35.294), 'NVT': (-26.879, -48.651),
    'NYO': (58.79, 16.911), 'NYT': (19.624, 96.201), 'OAK': (37.72, -122.221),
    'OAX': (16.999, -96.726), 'OCS': (0.911, 9.33), 'ODE': (55.475, 10.327),
    'ODS': (46.427, 30.673), 'OEC': (-9.198, 124.338), 'OGG': (20.896, -156.432),
    'OHD': (41.18, 20.742), 'OHS': (24.386, 56.625), 'OKA': (26.192, 127.64),
    'OKC': (35.393, -97.598), 'OKJ': (34.757, 133.855), 'OLB': (40.899, 9.518),
    'OMA': (41.303, -95.894), 'OMO': (43.282, 17.846), 'OMR': (47.025, 21.902),
    'OMS': (54.963, 73.312), 'ONT': (34.056, -117.601), 'OOL': (-28.166, 153.507),
    'OPO': (41.248, -8.681), 'ORD': (41.979, -87.905), 'ORF': (36.895, -76.201),
    'ORK': (51.841, -8.491), 'ORN': (35.621, -0.622), 'ORU': (-17.956, -67.076),
    'ORY': (48.729, 2.359), 'OSL': (60.194, 11.1), 'OSM': (36.306, 43.147),
    'OSR': (49.696, 18.111), 'OSS': (40.609, 72.793), 'OST': (51.2, 2.875),
    'OTP': (44.572, 26.103), 'OUA': (12.353, -1.512), 'OUD': (34.79, -1.926),
    'OUL': (64.93, 25.355), 'OVB': (55.02, 82.619), 'OVD': (43.564, -6.035),
    'OXB': (11.894, -15.654), 'OZG': (30.266, -5.861), 'OZH': (47.867, 35.315),
    'OZZ': (30.939, -6.909), 'PAD': (51.613, 8.617), 'PAP': (18.58, -72.293),
    'PBC': (19.158, -98.372), 'PBH': (27.403, 89.425), 'PBI': (26.683, -80.096),
    'PBM': (5.453, -55.188), 'PCL': (-8.378, -74.574), 'PDG': (-0.786, 100.28),
    'PDL': (37.741, -25.698), 'PDV': (42.068, 24.851), 'PDX': (45.589, -122.598),
    'PED': (50.015, 15.74), 'PEE': (57.915, 56.021), 'PEG': (43.096, 12.513),
    'PEK': (40.077, 116.597), 'PEN': (5.296, 100.276), 'PER': (-31.94, 115.967),
    'PEV': (45.989, 18.242), 'PEW': (33.994, 71.515), 'PFO': (34.718, 32.486),
    'PHC': (5.015, 6.95), 'PHE': (-20.383, 118.63), 'PHH': (28.184, 84.015),
    'PHL': (39.872, -75.241), 'PHX': (33.435, -112.006), 'PIE': (27.91, -82.687),
    'PIK': (55.501, -4.577), 'PIO': (-13.745, -76.22), 'PIT': (40.492, -80.233),
    'PKC': (53.169, 158.451), 'PKX': (39.501, 116.414), 'PKZ': (15.134, 105.78),
    'PLQ': (55.973, 21.094), 'PLS': (21.774, -72.268), 'PLX': (50.351, 80.234),
    'PLZ': (-33.99, 25.617), 'PMC': (-41.443, -73.094), 'PMI': (39.552, 2.739),
    'PMO': (38.176, 13.091), 'PMV': (10.913, -63.967), 'PNH': (11.547, 104.845),
    'PNK': (-0.152, 109.404), 'PNQ': (18.582, 73.92), 'PNR': (-4.816, 11.887),
    'PNS': (30.473, -87.187), 'POA': (-29.994, -51.167), 'POG': (-0.712, 8.754),
    'POM': (-9.443, 147.22), 'POS': (10.595, -61.338), 'POZ': (52.422, 16.823),
    'PPG': (-14.331, -170.71), 'PPK': (54.776, 69.187), 'PPS': (9.742, 118.759),
    'PPT': (-17.553, -149.607), 'PQC': (10.17, 103.994), 'PRG': (50.101, 14.26),
    'PRN': (42.573, 21.036), 'PSA': (43.684, 10.393), 'PSD': (31.279, 32.241),
    'PSP': (33.83, -116.507), 'PSR': (42.431, 14.183), 'PTG': (-23.845, 29.459),
    'PTP': (16.265, -61.533), 'PTY': (9.071, -79.383), 'PUJ': (18.567, -68.365),
    'PUQ': (-53.003, -70.855), 'PUS': (35.18, 128.938), 'PUY': (44.894, 13.922),
    'PVD': (41.725, -71.426), 'PVG': (31.143, 121.805), 'PVH': (-8.708, -63.902),
    'PVR': (20.68, -105.254), 'PWM': (43.646, -70.309), 'PWQ': (52.195, 77.073),
    'PYK': (35.776, 50.827), 'PZO': (8.289, -62.76), 'PZU': (19.435, 37.234),
    'QRO': (20.619, -100.186), 'RAI': (14.941, -23.485), 'RAK': (31.605, -8.036),
    'RAR': (-21.203, -159.806), 'RBA': (34.051, -6.752), 'RBR': (-9.869, -67.894),
    'RDU': (35.879, -78.787), 'REC': (-8.127, -34.923), 'RES': (-27.45, -59.056),
    'REU': (41.148, 1.168), 'RGL': (-51.609, -69.309), 'RGN': (16.907, 96.133),
    'RHO': (36.405, 28.086), 'RIC': (37.505, -77.32), 'RIX': (56.921, 23.971),
    'RIY': (14.662, 49.375), 'RJK': (45.216, 14.571), 'RKT': (25.614, 55.939),
    'RKZ': (29.351, 89.299), 'RMF': (25.556, 34.592), 'RMI': (44.02, 12.612),
    'RML': (6.822, 79.886), 'RMO': (46.928, 28.932), 'RMQ': (24.265, 120.621),
    'RMU': (37.803, -1.125), 'RNO': (39.499, -119.768), 'ROB': (6.234, -10.362),
    'ROC': (43.119, -77.672), 'ROP': (14.173, 145.241), 'ROR': (7.367, 134.544),
    'ROS': (-32.904, -60.785), 'ROV': (47.494, 39.925), 'RSI': (25.628, 37.089),
    'RSW': (26.535, -81.753), 'RTB': (16.317, -86.523), 'RTM': (51.957, 4.437),
    'RUH': (24.958, 46.699), 'RUN': (-20.89, 55.519), 'RVN': (66.563, 25.83),
    'RZE': (50.11, 22.024), 'RZV': (41.18, 40.849), 'SAG': (19.689, 74.374),
    'SAH': (15.476, 44.22), 'SAI': (13.37, 104.224), 'SAL': (13.444, -89.056),
    'SAN': (32.734, -117.19), 'SAP': (15.453, -87.924), 'SAT': (29.534, -98.47),
    'SAV': (32.127, -81.2), 'SAW': (40.899, 29.309), 'SBD': (34.097, -117.237),
    'SBZ': (45.786, 24.087), 'SCL': (-33.393, -70.786), 'SCO': (43.86, 51.091),
    'SCQ': (42.896, -8.415), 'SCR': (61.165, 12.834), 'SCU': (19.975, -75.836),
    'SCV': (47.688, 26.354), 'SDF': (38.171, -85.735), 'SDJ': (38.14, 140.917),
    'SDQ': (18.43, -69.669), 'SDU': (-22.91, -43.163), 'SEA': (47.448, -122.31),
    'SEZ': (-4.674, 55.522), 'SFB': (28.774, -81.235), 'SFO': (37.62, -122.375),
    'SFS': (14.795, 120.272), 'SGC': (61.341, 73.406), 'SGN': (10.819, 106.652),
    'SHA': (31.198, 121.334), 'SHE': (41.64, 123.484), 'SHJ': (25.329, 55.517),
    'SHO': (-26.359, 31.717), 'SID': (16.741, -22.949), 'SIN': (1.35, 103.994),
    'SIP': (45.052, 33.975), 'SJC': (37.362, -121.929), 'SJD': (23.152, -109.721),
    'SJJ': (43.825, 18.331), 'SJO': (9.994, -84.209), 'SJU': (18.439, -66.002),
    'SJW': (38.281, 114.697), 'SKB': (17.311, -62.719), 'SKD': (39.702, 66.981),
    'SKG': (40.519, 22.97), 'SKO': (12.916, 5.208), 'SKP': (41.958, 21.623),
    'SKT': (32.536, 74.365), 'SKX': (54.125, 45.212), 'SLA': (-24.856, -65.486),
    'SLC': (40.789, -111.98), 'SLL': (17.039, 54.091), 'SLZ': (-2.586, -44.235),
    'SMF': (38.695, -121.591), 'SNA': (33.675, -117.869), 'SNC': (-2.21, -80.985),
    'SNN': (52.702, -8.925), 'SNU': (22.492, -79.943), 'SOC': (-7.516, 110.757),
    'SOF': (42.696, 23.418), 'SPU': (43.539, 16.298), 'SPX': (30.108, 30.896),
    'SRE': (-19.247, -65.15), 'SRG': (-6.971, 110.373), 'SRQ': (27.395, -82.554),
    'SRX': (31.059, 16.597), 'SSA': (-12.909, -38.322), 'SSG': (3.755, 8.709),
    'SSH': (27.977, 34.395), 'STI': (19.404, -70.604), 'STL': (38.749, -90.37),
    'STN': (51.885, 0.235), 'STR': (48.69, 9.222), 'STT': (18.337, -64.977),
    'STV': (21.116, 72.743), 'SUB': (-7.38, 112.787), 'SUF': (38.906, 16.246),
    'SUV': (-18.044, 178.561), 'SVD': (13.16, -61.149), 'SVG': (58.877, 5.638),
    'SVO': (55.977, 37.411), 'SVQ': (37.418, -5.893), 'SVX': (56.743, 60.803),
    'SWA': (23.552, 116.503), 'SXB': (48.538, 7.628), 'SXM': (18.041, -63.109),
    'SXR': (33.987, 74.774), 'SYD': (-33.946, 151.177), 'SYR': (43.111, -76.106),
    'SYX': (18.303, 109.412), 'SYZ': (29.539, 52.59), 'SZB': (3.131, 101.549),
    'SZG': (47.793, 13.004), 'SZX': (22.639, 113.803), 'SZZ': (53.585, 14.902),
    'TAB': (11.15, -60.831), 'TAE': (35.894, 128.657), 'TAG': (9.573, 123.77),
    'TAK': (34.215, 134.015), 'TAO': (36.362, 120.088), 'TAS': (41.258, 69.281),
    'TAZ': (41.76, 59.836), 'TBS': (41.669, 44.955), 'TBU': (-21.241, -175.149),
    'TBZ': (38.134, 46.235), 'TET': (-16.105, 33.64), 'TFN': (28.483, -16.342),
    'TFS': (28.044, -16.573), 'TFU': (30.313, 104.441), 'TGD': (42.359, 19.252),
    'THR': (35.689, 51.314), 'TIA': (41.415, 19.721), 'TIF': (21.485, 40.544),
    'TIJ': (32.541, -116.97), 'TIR': (13.632, 79.54), 'TJM': (57.179, 65.328),
    'TJU': (37.988, 69.805), 'TKK': (7.462, 151.843), 'TKS': (34.133, 134.608),
    'TKU': (60.514, 22.263), 'TLC': (19.337, -99.566), 'TLL': (59.413, 24.833),
    'TLM': (35.013, -1.457), 'TLS': (43.629, 1.364), 'TLV': (32.011, 34.887),
    'TML': (9.554, -0.866), 'TMM': (-18.114, 49.392), 'TMP': (61.414, 23.604),
    'TMR': (22.811, 5.451), 'TMS': (0.378, 6.712), 'TNA': (36.857, 117.216),
    'TNG': (35.732, -5.921), 'TNN': (22.95, 120.206), 'TNR': (-18.797, 47.479),
    'TOF': (56.38, 85.208), 'TOM': (16.73, -3.008), 'TOS': (69.683, 18.919),
    'TPA': (27.976, -82.533), 'TPE': (25.078, 121.233), 'TQO': (20.172, -87.66),
    'TRD': (63.458, 10.924), 'TRF': (59.187, 10.259), 'TRN': (45.201, 7.65),
    'TRS': (45.828, 13.467), 'TRU': (-8.082, -79.109), 'TRV': (8.482, 76.92),
    'TRW': (1.382, 173.147), 'TRZ': (10.763, 78.718), 'TSA': (25.067, 121.553),
    'TSF': (45.648, 12.194), 'TSN': (39.124, 117.346), 'TSR': (45.81, 21.338),
    'TTU': (35.594, -5.32), 'TUC': (-26.837, -65.104), 'TUK': (25.985, 63.029),
    'TUL': (36.197, -95.886), 'TUN': (36.851, 10.227), 'TUS': (32.115, -110.938),
    'TUU': (28.371, 36.625), 'TXN': (29.733, 118.256), 'TYN': (37.747, 112.628),
    'TYS': (35.811, -83.994), 'TZL': (44.46, 18.724), 'UBN': (47.647, 106.82),
    'UDJ': (48.634, 22.263), 'UET': (30.251, 66.938), 'UFA': (54.557, 55.874),
    'UGC': (41.583, 60.643), 'UIO': (-0.125, -78.354), 'UKB': (34.633, 135.224),
    'UKK': (50.035, 82.496), 'ULH': (26.484, 38.117), 'ULN': (47.843, 106.767),
    'UME': (63.792, 20.283), 'UPG': (-5.076, 119.554), 'URA': (51.152, 51.544),
    'URC': (43.914, 87.479), 'USM': (9.548, 100.062), 'UTH': (17.386, 102.789),
    'UTP': (12.68, 101.005), 'UUD': (51.809, 107.44), 'UUS': (46.885, 142.717),
    'UVF': (13.733, -60.953), 'UYU': (-20.441, -66.858), 'VAA': (63.05, 21.763),
    'VAR': (43.232, 27.825), 'VAV': (-18.585, -173.962), 'VBY': (57.663, 18.346),
    'VCA': (10.083, 105.709), 'VCE': (45.505, 12.352), 'VCP': (-23.007, -47.135),
    'VER': (19.14, -96.189), 'VFA': (-18.097, 25.837), 'VGA': (16.53, 80.805),
    'VIE': (48.11, 16.57), 'VIL': (23.718, -15.932), 'VIX': (-20.258, -40.285),
    'VKO': (55.591, 37.262), 'VLC': (39.489, -0.481), 'VLI': (-17.699, 168.32),
    'VLN': (10.15, -67.928), 'VNO': (54.634, 25.286), 'VNS': (25.452, 82.863),
    'VOG': (48.781, 44.339), 'VRA': (23.034, -81.435), 'VRN': (45.395, 10.887),
    'VSA': (17.994, -92.818), 'VST': (59.589, 16.634), 'VTE': (17.985, 102.567),
    'VTZ': (17.724, 83.228), 'VVI': (-17.645, -63.135), 'VVO': (43.396, 132.148),
    'VXE': (16.833, -25.055), 'WAW': (52.166, 20.967), 'WDH': (-22.48, 17.471),
    'WLG': (-41.327, 174.807), 'WLS': (-13.239, -176.199), 'WMI': (52.451, 20.652),
    'WNZ': (27.911, 120.853), 'WRO': (51.104, 16.882), 'WSI': (-33.883, 150.713),
    'WTB': (-27.558, 151.793), 'WUH': (30.775, 114.214), 'WUX': (31.497, 120.43),
    'WVB': (-22.979, 14.647), 'XBJ': (32.897, 59.281), 'XIY': (34.442, 108.762),
    'XMN': (24.544, 118.127), 'XNN': (36.528, 102.04), 'XPL': (14.382, -87.621),
    'YAP': (9.499, 138.083), 'YCU': (35.118, 111.034), 'YEG': (53.31, -113.58),
    'YHZ': (44.881, -63.509), 'YIA': (-7.905, 110.057), 'YIW': (29.342, 120.031),
    'YKS': (62.093, 129.771), 'YLW': (49.956, -119.378), 'YNB': (24.144, 38.063),
    'YNT': (37.66, 120.978), 'YNY': (38.06, 128.67), 'YNZ': (33.428, 120.205),
    'YOW': (45.322, -75.669), 'YQB': (46.791, -71.393), 'YUL': (45.468, -73.742),
    'YVR': (49.194, -123.184), 'YWG': (49.91, -97.24), 'YXE': (52.171, -106.701),
    'YYC': (51.119, -114.01), 'YYJ': (48.647, -123.428), 'YYT': (47.619, -52.752),
    'YYZ': (43.676, -79.629), 'ZAD': (44.097, 15.354), 'ZAG': (45.743, 16.069),
    'ZAH': (29.476, 60.906), 'ZAM': (6.922, 122.06), 'ZAZ': (41.666, -1.042),
    'ZCO': (-38.926, -72.651), 'ZHA': (21.482, 110.59), 'ZIA': (55.553, 38.15),
    'ZIH': (17.602, -101.461), 'ZNZ': (-6.222, 39.225), 'ZQN': (-45.019, 168.746),
    'ZRH': (47.458, 8.548), 'ZSA': (24.063, -74.523), 'ZSE': (-21.319, 55.423),
    'ZUH': (22.006, 113.376), 'ZYL': (24.964, 91.865),
}

@app.route("/book/world.json")
def book_world():
    """Basemap for /book map mode. Static, so it caches for a day — the page
    fetches it once and never talks to a tile server (no third party sees a
    visitor, which is what the Datenschutz page promises)."""
    resp = jsonify({"path": _WORLD_OUTLINE, "proj": "equirectangular"})
    resp.headers["Cache-Control"] = "public, max-age=86400"
    return resp


@app.route("/api/book/map")
def api_book_map():
    """Departure airports for /book map mode — every airport with an upcoming
    published departure, with its position and what leaves from it.

    Reads the same snapshot as the card list (_latest_assignments, unfiltered),
    so a marker and the flights you get when you click it can never disagree.
    Airports missing from _AIRPORT_LL come back under `unplaced` instead of
    quietly vanishing, so a new destination is visible even before it is
    mappable."""
    try:
        conn = _db()
    except Exception as e:
        return jsonify({"error": str(e)}), 503
    try:
        stats, _hist = _booking_model(conn)
        if stats is not None:
            legs = _upcoming_legs(conn)
            # each leg of a multi-leg flight departs where it departs (LH568
            # FRA-LOS-SSG: one departure at FRA, one at LOS)
            rows = [(l["flight_date"], l["airline"], l["flight_number"], l["latest_tail"],
                     l["fleet_type"], d, a, l["seat_config"])
                    for l in legs
                    for d, a in zip(booking_model.itinerary(l), booking_model.itinerary(l)[1:])]
        else:
            rows = [r[:7] + (None,) for r in _latest_assignments(conn)]
        names = {a["code"]: a["name"] for a in _book_airports(conn)}
        alleg = _allegris_tails(conn)
        cabins = _cabin_configs(conn)
    finally:
        conn.close()

    agg = {}
    for (fdate, _airline, _fnum, reg, atype, d, a, sold) in rows:
        if not d:
            continue
        e = agg.setdefault(d, {"flights": 0, "dests": set(),
                               "types": set(), "next": None, "rows": []})
        e["flights"] += 1
        # one row per departure so the page can filter markers by type, tail
        # and cabin without asking again: [type, tail, allegris, has First]
        reg = (reg or "").strip()
        e["rows"].append([_CANON_SHORT.get(atype, atype), reg, reg in alleg,
                          bool((_parse_seat_config(sold or cabins.get(reg)) or {}).get("F"))])
        if a:
            e["dests"].add(a)
        short = _CANON_SHORT.get(atype, atype)
        if short:
            e["types"].add(short)
        if e["next"] is None or fdate < e["next"]:
            e["next"] = fdate

    airports, unplaced = [], []
    for code, e in sorted(agg.items()):
        rec = {"code": code, "name": names.get(code) or code,
               "flights": e["flights"], "dests": sorted(e["dests"]),
               "types": sorted(e["types"]), "rows": e["rows"],
               "next": e["next"].isoformat() if e["next"] else None}
        ll = _AIRPORT_LL.get(code)
        if ll:
            rec["lat"], rec["lon"] = ll
            airports.append(rec)
        else:
            unplaced.append(rec)
    return jsonify({"airports": airports, "unplaced": unplaced,
                    "generated": datetime.now(timezone.utc).isoformat()})


@app.route("/api/book/network")
def api_book_network():
    """The route network for /book map mode's Network layer: every widebody
    route flown in the last ?weeks= (default 8), both directions merged, with
    legs per tail — plus each tail's type, Allegris and First flags, so the page
    filters by fleet, cabin or one tail locally. From the leg layer (the tail
    that actually flew), not the published plan."""
    try:
        weeks = min(max(int(request.args.get("weeks") or 8), 1), booking_model.HISTORY_WEEKS)
    except ValueError:
        return jsonify({"error": "weeks must be a number"}), 400
    try:
        conn = _db()
    except Exception as e:
        return jsonify({"error": str(e)}), 503
    try:
        stats, hist = _booking_model(conn)
        if stats is None:
            return jsonify({"error": "the network needs the leg layer (migration 010)"}), 503
        names = {a["code"]: a["name"] for a in _book_airports(conn)}
        alleg = _allegris_tails(conn)
        cabins = _cabin_configs(conn)
    finally:
        conn.close()

    cut = datetime.now(timezone.utc) - timedelta(weeks=weeks)
    tail_first = {r: bool((_parse_seat_config(c) or {}).get("F")) for r, c in cabins.items()}
    routes = leg_stats.network([l for l in hist if l["dep_utc"] and l["dep_utc"] >= cut
                                and l["fleet_type"] in _SCHEDULE_TYPES], tail_first)
    regs = {r for rt in routes for r in rt["tails"]}
    codes = {c for rt in routes for c in (rt["a"], rt["b"])}
    tails = {r: {"type": _CANON_SHORT.get(stats.tail_type.get(r), stats.tail_type.get(r)),
                 "allegris": r in alleg,
                 "first": bool((_parse_seat_config(cabins.get(r)) or {}).get("F"))} for r in regs}
    airports = {c: {"name": names.get(c) or c, "lat": _AIRPORT_LL[c][0], "lon": _AIRPORT_LL[c][1]}
                for c in codes if c in _AIRPORT_LL}
    return jsonify({"weeks": weeks, "routes": routes, "tails": tails, "airports": airports,
                    "unplaced": sorted(codes - set(airports)),
                    "generated": datetime.now(timezone.utc).isoformat()})


# Insights tab -> member aircraft types, in display order. A family aggregates
# every variant, incl. the not-yet-delivered ones (same rationale as
# _SCHEDULE_TYPES): they show up the day the collector first sees one. Since
# 2026-11-07 the 747-8 and the A380 only, as _SCHEDULE_TYPES (until then also
# "B787": ("B788", "B789", "B78X") and "A350": ("A359", "A35K")); the monitor
# on / counts these families too.
_INSIGHT_FAMILIES = {
    "B748": ("B748",),
    "A388": ("A388",),
}


@app.route("/api/insights")
def api_insights():
    """The fleet field guide for one aircraft family (leg_stats.insights), from
    the leg layer — the tail FIS reports as having flown each flight: when a
    published tail can be trusted, which routes hold best, what a tail flies
    next from the hub, who flies where, the fleet calendar and what changed
    lately. Backward-looking; the predictions live on /book. `type` is a
    family or one of its members (the /airframe page links its tail's type)."""
    atype = (request.args.get("type") or "B748").strip().upper()
    family = next((f for f, m in _INSIGHT_FAMILIES.items() if atype == f or atype in m), "B748")
    try:
        return jsonify(_INSIGHTS_DATA[family].get())
    except Exception as e:
        return jsonify({"error": str(e)}), 503


def _build_insights(family):
    def build(conn):
        _stats, hist = _booking_model(conn)
        if hist is None:
            raise RuntimeError("insights need the leg layer (migration 010)")
        # twice the calendar: a tail parked since before it still gets its row
        legs = [_leg_from_row(r) for r in _q(
            conn, _leg_sql(conn) + " WHERE fleet_type = ANY(%s) AND flight_date >= CURRENT_DATE - %s"
                                   " ORDER BY dep_utc",
            (list(_INSIGHT_FAMILIES[family]), 2 * leg_stats.CALENDAR_DAYS))]
        return leg_stats.insights(legs, hist, _INSIGHT_FAMILIES, family, datetime.now(timezone.utc))
    return build


# Kept warm (warm.py), one per family, rebuilt hourly: the page looks back over
# weeks of flown legs (0.3-1.1 s a family), which gain a day's worth at a time.
_INSIGHTS_DATA = {f: warm.Payload(3600, _build_insights(f), _db) for f in _INSIGHT_FAMILIES}


_SCHEDULE = {
    "title": "Schedule | LH Fleet",
    "current": "/schedule",
    "styles": ("schedule.css",),
    "scripts": ("page.js", "flight.js", "schedule.js"),
    # One chart is the page, so its section carries no index and no title, and
    # its filters stand in the lead; the type squares are legend and control.
    "main": """\
    <section class="fp-sec fp-sec--lead">
      <div class="fp-sec__label"><div class="lead-label">
        <p class="fp-label">SCHED &middot; Airframe rotation</p>
      </div></div>
      <div class="fp-sec__body">
        <h1 class="fp-display">Schedule</h1>
        <div id="state"><p class="fp-status state state--wait">Loading</p></div>
        <div class="filters" id="filters" hidden>
          <input class="input" id="filter" type="search" placeholder="Tail, airport or flight, e.g. HND" aria-label="Filter by tail, airport or flight">
          <div class="tchks" role="group" aria-label="Types shown">
            <span id="typechk"></span>
            <span class="tchk off" id="allegchk" role="checkbox" aria-checked="false" tabindex="0" title="Show only airframes with the Allegris cabin"><span class="abadge">A</span>Allegris only</span>
          </div>
          <div class="fp-seg" id="span" role="group" aria-label="Days shown" hidden>
            <button type="button" data-to="now" class="is-on" aria-pressed="true">From now</button>
            <button type="button" data-to="far" aria-pressed="false">Days 5&ndash;9</button>
          </div>
        </div>
      </div>
    </section>
    <section class="fp-sec sec--wide" id="rotation" aria-label="Rotation" hidden>
      <div class="fp-sec__body">
        <div class="gantt fp-reg"><div class="gantt-scroll"><div class="gantt-inner" id="gantt"></div></div></div>
        <div class="key">
          <div><b>Bars</b>
            <span><i class="k-flown"></i>flew as planned</span>
            <span><i class="k-sure"></i>likely to hold, 85%+</span>
            <span><i class="k-plan"></i>could still change, 60&ndash;84%</span>
            <span><i class="k-loose"></i>often changes, under 60%</span>
            <span><i class="k-extra"></i>unplanned</span>
            <span><i class="k-slot"></i>planned slot</span>
          </div>
          <div><b>Marks</b>
            <span><i class="k-swap"></i>swap</span>
            <span>&#9733; your tails</span>
          </div>
        </div>
        <details class="fold">
          <summary class="fold__sum">How to read this</summary>
          <p class="aside">Times in Frankfurt local; a bar is as long as the flight. The ink <b>NOW</b> line splits past from plan. To its <b>left</b>, solid bars are what each tail actually did (ADS-B), a hatched bar is an unplanned flight, and a grey dashed one a <b>planned slot</b> not yet tracked. To the <b>right</b>, the surer it is that this tail flies a planned flight, the more solid its bar: dashed under 60%, framed from 60 to 84%, filled light from 85%. Click it for the exact <b>chance</b>, worked out from how often tails published that far ahead kept their flight in the last eight weeks and from where each aircraft will be. A flight not read for 36 hours is dashed too. A grey strip at the end of a bar marks a leg whose tail was <b>swapped</b>. The chart goes on to <b>day 9</b> on the right: scroll sideways, or <b>Days 5&ndash;9</b> above. Your tails (the ones you planned on <a class="tail-link" href="/book">Catch a Tail</a>, remembered in this browser) are starred and grouped up top, above a dashed rule. A faint tie-line links a tail&rsquo;s out and back legs across the time it is <b>parked away from base</b>. Click a leg for details; click a tail for its airframe page.</p>
        </details>
      </div>
    </section>""",
}


_BOOK = {
    "title": "Catch a Tail | LH Fleet",
    "current": "/book",
    "styles": ("book.css",),
    "scripts": ("page.js", "flight.js", "book.js"),
    "main": """\
    <section class="fp-sec fp-sec--lead">
      <div class="fp-sec__label"><div class="lead-label">
        <p class="fp-label">Book &middot; Airframe finder</p>
      </div></div>
      <div class="fp-sec__body">
        <h1 class="fp-display">Catch a Tail</h1>
        <div class="query">
          <div class="fp-seg" id="modes" role="group" aria-label="What to look up">
            <button type="button" id="m-plan" data-mode="plan" class="is-on" aria-pressed="true">Plan</button>
            <button type="button" id="m-tail" data-mode="tail" aria-pressed="false">By tail</button>
            <button type="button" id="m-route" data-mode="route" aria-pressed="false">By route</button>
            <button type="button" id="m-map" data-mode="map" aria-pressed="false">By location</button>
          </div>
          <div class="searchbar">
            <input class="input" id="plan-in" type="text" placeholder="your tail, e.g. D-ABYN" list="targets" autocomplete="off" aria-label="Your tail">
            <datalist id="targets"></datalist>
            <input class="input" id="tail-in" type="text" placeholder="registration, e.g. D-ABYN" style="display:none" aria-label="Registration">
            <div class="tokbox" id="dep-box">
              <span class="boxlbl">from</span>
              <input id="dep-in" type="text" placeholder="add airport, e.g. FRA" autocomplete="off" aria-label="From">
              <div class="sugg" id="dep-sugg"></div>
            </div>
            <div class="tokbox" id="arr-box">
              <span class="boxlbl">to</span>
              <input id="arr-in" type="text" placeholder="add airport, e.g. HND" autocomplete="off" aria-label="To">
              <div class="sugg" id="arr-sugg"></div>
            </div>
            <div class="datebox" id="date-box">
              <span class="boxlbl">dates</span>
              <input id="plan-from" type="date" aria-label="first date">
              <span class="dsep">&ndash;</span>
              <input id="plan-to" type="date" aria-label="last date">
            </div>
            <button class="fp-btn" id="search-btn" type="button">Search</button>
          </div>
        </div>
      </div>
    </section>
    <section class="fp-sec sec--wide" id="map-sec" hidden>
      <header class="fp-sec__label">
        <span class="fp-index">01</span><h2 class="fp-sec__title">Map</h2>
        <div class="fp-sec__note filters">
          <div class="fp-seg" id="map-layer" role="group" aria-label="What the map shows"><button type="button" data-v="up" class="is-on">Upcoming</button><button type="button" data-v="net">Network</button></div>
          <input class="input" id="map-tail" type="text" placeholder="only one tail, e.g. D-ABYN" list="targets" autocomplete="off" aria-label="show one tail only">
        </div>
      </header>
      <div class="fp-sec__body">
        <div class="maphead">
          <span id="map-hint">Marker size = departures published; click an airport to see them</span>
          <span class="pick" id="map-pick"></span>
          <span id="map-count"></span>
        </div>
        <div class="mapwrap fp-reg" id="mapwrap">
          <svg class="mapsvg" id="mapsvg" role="group"
               aria-label="World map of airports with upcoming Lufthansa departures"></svg>
          <div class="mapctl">
            <button type="button" id="map-in" aria-label="Zoom in" title="Zoom in">+</button>
            <button type="button" id="map-out" aria-label="Zoom out" title="Zoom out">&minus;</button>
            <button type="button" class="sm" id="map-fit" aria-label="Reset view" title="Reset view">FIT</button>
          </div>
          <div class="maptip" id="maptip"></div>
        </div>
        <p class="mapnote" id="mapnote" style="display:none"></p>
      </div>
    </section>
    <section class="fp-sec fp-sec--tint sec--wide" id="results-sec">
      <header class="fp-sec__label">
        <span class="fp-index" id="results-index">01</span><h2 class="fp-sec__title">Flights</h2>
        <div class="fp-sec__note filterbar" id="filterbar" hidden>
          <span class="fchk" data-fam="747" role="checkbox" aria-checked="true" tabindex="0"><span class="sw t748"></span>747-8</span>
          <span class="fchk" data-fam="A380" role="checkbox" aria-checked="true" tabindex="0"><span class="sw t388"></span>A380</span>
          <span class="flabel" hidden>Allegris</span>
          <div class="fp-seg" id="f-alleg" hidden><button type="button" class="is-on" data-v="any">any</button><button type="button" data-v="yes">yes</button><button type="button" data-v="no">no</button></div>
          <span class="flabel">First</span>
          <div class="fp-seg" id="f-first"><button type="button" class="is-on" data-v="any">any</button><button type="button" data-v="yes">yes</button><button type="button" data-v="no">no</button></div>
          <button class="fp-btn" id="f-reset" type="button">Reset</button>
        </div>
      </header>
      <div class="fp-sec__body">
        <div class="results" id="results"><p class="empty" data-prompt>Enter the tail you want to fly, e.g. D-ABYN, and optionally a route and dates: every flight is ranked by the chance that your tail operates it.</p></div>
      </div>
    </section>""",
}


_INSIGHTS = {
    "title": "Fleet Insights | LH Fleet",
    "current": "/insights",
    "styles": ("figure.css", "insights.css"),
    "scripts": ("page.js", "figure.js", "insights.js"),
    "main": """\
    <section class="fp-sec fp-sec--lead">
      <div class="fp-sec__label"><div class="lead-label">
        <p class="fp-label">Insights &middot; Field guide</p>
      </div></div>
      <div class="fp-sec__body">
        <h1 class="fp-display">Insights</h1>
        <div class="filters"><div class="fp-seg" id="fleets" role="group" aria-label="Fleet"></div></div>
        <p class="fp-lede" id="lede"><span class="fp-status state state--wait">Loading</span></p>
        <p class="fp-label">From Lufthansa flight status</p>
      </div>
    </section>""",
}


_AIRFRAME = {
    "title": "Airframe | LH Fleet",
    "current": None,
    "styles": ("airframe.css",),
    "scripts": ("page.js", "airframe.js"),
    "main": """\
    <section class="fp-sec fp-sec--lead">
      <div class="fp-sec__label"><div class="lead-label">
        <p class="fp-label">Airframe &middot; Profile &amp; hard product</p>
        <div id="state"></div>
      </div></div>
      <div class="fp-sec__body">
        <h1 class="fp-display" id="reg">&nbsp;</h1>
        <p class="fp-lede" id="lede"></p>
        <p id="about"><span class="fp-status state state--wait">Loading</span></p>
        <ul class="fp-links" id="links"></ul>
      </div>
    </section>""",
}


# ── The pages ────────────────────────────────────────────────────────
# Every page is the chassis (chassis.py) around the lead and sections of its
# spec; the route decides nothing else. A literal: the preview tools read it
# together with the specs.
_PAGES = {
    "/": "_HOME",
    "/insights": "_INSIGHTS",
    "/impressum": "_IMPRESSUM",
    "/datenschutz": "_DATENSCHUTZ",
    "/fleet": "_FLEET",
    "/fleet/<icao24>": "_FLEET_DETAIL",
    "/airframe/<reg>": "_AIRFRAME",
    "/schedule": "_SCHEDULE",
    "/book": "_BOOK",
}


def _page(spec):
    return lambda **_: chassis.page(**spec)


for _route, _spec in _PAGES.items():
    app.add_url_rule(_route, "page" + _spec.lower(), _page(globals()[_spec]))


# ── Kept warm ────────────────────────────────────────────────────────
# Everything warm.py keeps, in the order a fresh process builds it: the start
# page first (where a visit lands), the Schedule with its cabin lookups, then
# the rest; about 10 s for the first round. At these timers the rebuilds cost
# about ten minutes of server time a day (measured 2026-10-14). The airframe
# photos walk the fleet on a thread of their own (photos.Keeper): its steps
# wait on Wikimedia, not on the database.
_WARM =[*_MON_PARTS.values(), _ALLEGRIS, _CABINS, _SCHEDULE_DATA,
         *_INSIGHTS_DATA.values(), _BOOK_AIRPORTS]

if os.environ.get("DASHBOARD_REFRESHER", "1") == "1":
    warm.start(_WARM)
    _PHOTO_KEEPER.start()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, debug=False)
