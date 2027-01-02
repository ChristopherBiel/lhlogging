-- ============================================================
-- Which airline of the Lufthansa Group flies where, per season
-- ============================================================
-- One row per timetable season, airline, hub and destination: flights a week
-- and the aircraft used, counted by lhlogging.group_timetable from one ordinary
-- week of AeroDataBox's airport timetables. Feeds the Network view on /book.
-- Counted figures only: the provider lets us keep those for good, but its
-- single flights for seven days at most.
--
-- A new table, nothing else changes. Without it, or while it is empty, the
-- Network view says that there is no timetable yet.
CREATE TABLE IF NOT EXISTS group_routes (
    season         CHAR(3)     NOT NULL,                -- 'W26' (begins in October 2026), 'S27'
    basis          VARCHAR(8)  NOT NULL,                -- flown|planned
    week_start     DATE        NOT NULL,                -- the Monday of the week counted
    airline        CHAR(2)     NOT NULL,                -- as sold: City Airlines counts as LH
    hub            CHAR(3)     NOT NULL,                -- IATA
    dest           CHAR(3)     NOT NULL,                -- IATA
    flights        SMALLINT    NOT NULL,                -- a week, one way
    flight_numbers TEXT        NOT NULL,                -- outbound, e.g. '716' or '400 404'; '' if only the way back was listed
    aircraft       JSONB       NOT NULL,                -- {"A350-900": 5, "A350-1000": 2}, a week
    loaded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),  -- when the timetable was read

    CONSTRAINT group_routes_pk PRIMARY KEY (season, airline, hub, dest)
);
