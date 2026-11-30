"""One-shot loader for TTC static GTFS data.

Downloads the City of Toronto's merged GTFS zip (all modes: subway,
streetcar, bus), computes scheduled headway per route per hour of day and
one-way travel time per route per direction, maps which surface routes feed
each subway station, and loads the results into TimescaleDB. Safe to re-run:
every table is fully refreshed.
"""

import csv
import io
import math
import os
import sys
import zipfile
from collections import defaultdict
from datetime import date
from statistics import median

import psycopg2
import psycopg2.extras
import requests

# "Merged GTFS - TTC Routes and Schedules" on open.toronto.ca — covers all
# modes, unlike the surface-only SurfaceGTFS.zip this project used originally.
GTFS_URL = os.environ.get(
    "GTFS_URL",
    "https://ckan0.cf.opendata.inter.prod-toronto.ca/dataset/b811ead4-6eaf-4adb-8408-d389fb5a069c/resource/c920e221-7a1c-488b-8c5b-6d8cd4e85eaf/download/completegtfs.zip",
)

# Surface stops within this distance of a subway station are considered to
# feed it. Tunable: large interchange stations (Kennedy, Finch, Scarborough
# Centre) have bus bays spread further out and may warrant a larger radius.
FEEDER_RADIUS_M = 300

EARTH_RADIUS_M = 6_371_000

SUBWAY_ROUTE_TYPE = 1


def haversine_m(lat1, lon1, lat2, lon2):
    """Great-circle distance in meters between two lat/lon points."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = phi2 - phi1
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlmb / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def db_connect():
    return psycopg2.connect(
        host=os.environ.get("DB_HOST", "localhost"),
        port=int(os.environ.get("DB_PORT", "5432")),
        dbname=os.environ.get("DB_NAME", "ttc_intelligence"),
        user=os.environ.get("DB_USER", "ttc"),
        password=os.environ.get("DB_PASSWORD", "ttc"),
    )


def download_gtfs(url):
    print(f"downloading static GTFS from {url} ...", flush=True)
    resp = requests.get(url, timeout=300)
    resp.raise_for_status()
    print(f"downloaded {len(resp.content) / 1_048_576:.1f} MB", flush=True)
    return zipfile.ZipFile(io.BytesIO(resp.content))


def read_csv(zf, name):
    with zf.open(name) as f:
        # utf-8-sig strips the BOM that GTFS files commonly start with
        yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))


def parse_hour(gtfs_time):
    """GTFS times can exceed 24:00:00 for trips running past midnight."""
    hour = int(gtfs_time.split(":", 1)[0])
    return hour % 24


def parse_seconds(gtfs_time):
    """GTFS clock time to seconds since the service-day start.

    GTFS times can exceed 24:00:00 for trips running past midnight; we keep the
    raw hour (no modulo) so a trip's last-stop time stays greater than its
    first-stop time and the subtraction gives a correct duration.
    """
    h, m, s = gtfs_time.split(":")
    return int(h) * 3600 + int(m) * 60 + int(s)


def select_weekday_services(zf):
    """Pick service_ids representing a single typical weekday.

    trips.txt spans every service pattern (weekday/Saturday/Sunday, often
    across multiple board periods), so counting all trips inflates
    trips-per-hour several-fold and produces absurd headways. We keep only
    services active on Wednesdays, preferring the board period that contains
    today; if today falls outside every period, we use the most recent one.
    Returns None if calendar.txt is missing (caller falls back to all trips).
    """
    try:
        rows = list(read_csv(zf, "calendar.txt"))
    except KeyError:
        return None

    weekday_rows = [r for r in rows if r.get("wednesday", "0").strip() == "1"]
    if not weekday_rows:
        return None

    # Feeds often contain several overlapping board periods; keeping more than
    # one double-counts every trip. Group services by their validity window
    # and keep exactly one window — the current one, else the most recent.
    groups = defaultdict(set)
    for r in weekday_rows:
        groups[(r.get("start_date", ""), r.get("end_date", ""))].add(r["service_id"])

    today = date.today().strftime("%Y%m%d")
    containing = [w for w in groups if w[0] <= today <= w[1]]
    window = max(containing) if containing else max(groups)
    return groups[window]


def compute_feeder_routes(stops, stop_routes, routes):
    """Map each subway station to the surface routes that feed it.

    Subway stations are identified as the parent stations of platform stops
    served by route_type=1 trips — location_type=1 alone is NOT reliable in
    the TTC merged feed (it also marks bus terminal loops like Westmore).

    Returns {(station_id, route_short_name): (station_name, min_distance_m)}.
    """
    subway_route_ids = {
        rid for rid, (_, rtype) in routes.items() if rtype == SUBWAY_ROUTE_TYPE
    }

    station_ids = set()
    for stop_id, rids in stop_routes.items():
        if rids & subway_route_ids and stop_id in stops:
            parent = stops[stop_id][4]
            if parent and parent in stops:
                station_ids.add(parent)

    # Surface stops: anything that has service from at least one non-subway
    # route and is not itself a station node.
    surface_stops = []
    for stop_id, rids in stop_routes.items():
        info = stops.get(stop_id)
        if info is None or info[3] == "1":
            continue
        surface_rids = rids - subway_route_ids
        if surface_rids:
            surface_stops.append((stop_id, info[0], info[1], surface_rids))

    feeders = {}
    # ~0.003 degrees latitude ≈ 330 m; cheap bounding-box prefilter so we
    # don't run haversine against every stop in the city for every station.
    lat_margin = math.degrees(FEEDER_RADIUS_M / EARTH_RADIUS_M) * 1.2
    for station_id in station_ids:
        s_lat, s_lon, s_name = stops[station_id][0], stops[station_id][1], stops[station_id][2]
        for _, lat, lon, surface_rids in surface_stops:
            if abs(lat - s_lat) > lat_margin:
                continue
            distance = haversine_m(s_lat, s_lon, lat, lon)
            if distance > FEEDER_RADIUS_M:
                continue
            for rid in surface_rids:
                short_name = routes[rid][0] or rid
                key = (station_id, short_name)
                existing = feeders.get(key)
                if existing is None or distance < existing[1]:
                    feeders[key] = (s_name, distance)

    return station_ids, feeders


def main():
    zf = download_gtfs(GTFS_URL)

    print("parsing routes.txt ...", flush=True)
    routes = {}
    for row in read_csv(zf, "routes.txt"):
        routes[row["route_id"]] = (
            row.get("route_short_name", ""),
            int(row["route_type"]) if row.get("route_type") else None,
        )
    print(f"  {len(routes)} routes", flush=True)

    weekday_services = select_weekday_services(zf)
    if weekday_services is None:
        print("calendar.txt missing or empty; counting all trips", flush=True)
    else:
        print(f"restricting to {len(weekday_services)} weekday service pattern(s)", flush=True)

    print("parsing trips.txt ...", flush=True)
    # trip_to_route drives headway computation (weekday service only); all_trips
    # feeds the trips lookup table used by the crowding estimator to resolve
    # direction_id from a live trip_id, because the TTC GTFS-RT feed does not
    # populate trip.direction_id. Live trips can belong to any service day, so
    # this table is NOT filtered to weekday services.
    trip_to_route = {}
    all_trips = []
    # For route_stops we must NOT merge stops across branch variants of a
    # route: each (route, direction) can run several shapes (branches,
    # short-turns), and mixing their stop_sequences produces a fake ordering.
    # Instead, pick the most-frequent shape per (route short name, direction)
    # as the representative path, and take stop sequences from one trip of
    # that shape only.
    shape_trip_counts = defaultdict(lambda: defaultdict(int))
    first_trip_of_shape = {}
    # One representative trip per shape_id, across all routes. The delay
    # predictor uses its stop pattern to translate a live vehicle's
    # (trip -> shape, current_stop_sequence) into an actual stop_id, because a
    # stop_sequence only means something within one shape: seq 20 on one
    # branch of a route is a different place than seq 20 on another.
    shape_rep_trip = {}
    for row in read_csv(zf, "trips.txt"):
        trip_id = row["trip_id"]
        route_id = row["route_id"]
        direction = row.get("direction_id", "")
        trip_shape = row.get("shape_id", "").strip()
        all_trips.append((
            trip_id,
            route_id,
            int(direction) if direction.strip() else None,
            trip_shape or None,
        ))
        if trip_shape:
            shape_rep_trip.setdefault(trip_shape, trip_id)

        if route_id in routes:
            short_name = routes[route_id][0] or route_id
            dir_id = int(direction) if direction.strip() else 0
            shape_id = row.get("shape_id", "").strip()
            shape_trip_counts[(short_name, dir_id)][shape_id] += 1
            first_trip_of_shape.setdefault((short_name, dir_id, shape_id), trip_id)

        if weekday_services is not None and row.get("service_id") not in weekday_services:
            continue
        trip_to_route[trip_id] = (route_id, direction or "0")

    # rep_trips: one representative trip per (route short name, direction),
    # from the dominant shape.
    rep_trips = {}
    for (short_name, dir_id), counts in shape_trip_counts.items():
        dominant_shape = max(counts.items(), key=lambda kv: kv[1])[0]
        rep_trips[first_trip_of_shape[(short_name, dir_id, dominant_shape)]] = (short_name, dir_id)
    print(f"  {len(all_trips)} trips total, {len(trip_to_route)} weekday trips, "
          f"{len(rep_trips)} representative (route, direction) trips", flush=True)

    print("parsing stops.txt ...", flush=True)
    # stop_id -> (lat, lon, name, location_type, parent_station)
    stops = {}
    for row in read_csv(zf, "stops.txt"):
        try:
            lat, lon = float(row["stop_lat"]), float(row["stop_lon"])
        except (KeyError, ValueError):
            continue
        stops[row["stop_id"]] = (
            lat, lon, row.get("stop_name", ""),
            row.get("location_type", "").strip(),
            row.get("parent_station", "").strip(),
        )
    print(f"  {len(stops)} stops", flush=True)

    all_trip_to_route = {trip_id: route_id for trip_id, route_id, _, _ in all_trips}
    rep_trip_to_shape = {trip_id: shape_id for shape_id, trip_id in shape_rep_trip.items()}

    print("parsing stop_times.txt (streaming, this is the big one) ...", flush=True)
    # One pass accumulates three things: the first and last stop of each trip
    # (by stop_sequence, with arrival_time) for headway and travel-time
    # computation, and the set of routes serving each stop (across all service
    # days) for the feeder-route mapping.
    trip_first_arrival = {}
    trip_last_arrival = {}
    stop_routes = defaultdict(set)
    # (route short name, direction) -> [(stop_sequence, stop_id)] from that
    # pair's single representative trip (dominant shape) only.
    rep_route_stops = defaultdict(list)
    # shape_id -> [(stop_sequence, stop_id)] from that shape's representative trip.
    shape_stops = defaultdict(list)
    rows = 0
    for row in read_csv(zf, "stop_times.txt"):
        rows += 1
        trip_id = row["trip_id"]

        route_id = all_trip_to_route.get(trip_id)
        if route_id is not None:
            stop_routes[row["stop_id"]].add(route_id)

        rep_key = rep_trips.get(trip_id)
        if rep_key is not None:
            seq_raw = row.get("stop_sequence", "").strip()
            if seq_raw:
                rep_route_stops[rep_key].append((int(seq_raw), row["stop_id"]))

        rep_shape = rep_trip_to_shape.get(trip_id)
        if rep_shape is not None:
            seq_raw = row.get("stop_sequence", "").strip()
            if seq_raw:
                shape_stops[rep_shape].append((int(seq_raw), row["stop_id"]))

        arrival = row.get("arrival_time", "").strip()
        if not arrival:
            continue
        seq = int(row["stop_sequence"])
        current = trip_first_arrival.get(trip_id)
        if current is None or seq < current[0]:
            trip_first_arrival[trip_id] = (seq, arrival)
        latest = trip_last_arrival.get(trip_id)
        if latest is None or seq > latest[0]:
            trip_last_arrival[trip_id] = (seq, arrival)
    print(f"  {rows} stop_time rows, {len(trip_first_arrival)} trips with arrivals, "
          f"{len(stop_routes)} stops with service", flush=True)

    # One row per stop per (route short name, direction), in the dominant
    # shape's actual visiting order — geographically continuous by
    # construction. A shape may visit a stop twice (loops); keep the first.
    route_stops = []
    for (short_name, dir_id), seq_stops in rep_route_stops.items():
        seen = set()
        for seq, stop_id in sorted(seq_stops):
            info = stops.get(stop_id)
            if info is None or stop_id in seen:
                continue
            seen.add(stop_id)
            route_stops.append((short_name, dir_id, stop_id, info[2], info[0], info[1], seq))
    print(f"computed {len(route_stops)} route-stop rows "
          f"across {len(rep_route_stops)} (route, direction) paths", flush=True)

    # Count trips per route per direction per hour, based on each trip's first
    # departure. Keyed by route_short_name (e.g. "504"), not the TTC-internal
    # GTFS route_id, because the GTFS-RT vehicle-positions feed identifies
    # routes by number — this is the key the delay predictor joins on.
    trips_per_hour = defaultdict(int)
    for trip_id, (_, arrival) in trip_first_arrival.items():
        mapping = trip_to_route.get(trip_id)
        if mapping is None:
            continue
        route_id, direction = mapping
        if route_id not in routes:
            continue
        short_name = routes[route_id][0] or route_id
        trips_per_hour[(short_name, parse_hour(arrival), direction)] += 1

    # Per-direction headway: what the delay predictor compares against, since
    # it measures actual headway per direction too. Directions can differ a
    # lot (peak-direction service, one-way short turns), so comparing one
    # direction against the other direction's schedule invents delay.
    direction_headways = {
        (route, int(direction) if str(direction).strip() else 0, hour): 60.0 / count
        for (route, hour, direction), count in trips_per_hour.items()
        if count > 0
    }
    print(f"computed {len(direction_headways)} (route, direction, hour) headway entries", flush=True)

    # Route-level headway (kept for the crowding estimator, and as the delay
    # predictor's fallback). Headway is a per-direction quantity: summing both
    # directions would halve it artificially, so use the busier direction's
    # trip count per (route, hour).
    max_dir_count = defaultdict(int)
    for (route, hour, _), count in trips_per_hour.items():
        key = (route, hour)
        max_dir_count[key] = max(max_dir_count[key], count)

    headways = {
        key: 60.0 / count for key, count in max_dir_count.items() if count > 0
    }
    print(f"computed {len(headways)} (route, hour) headway entries", flush=True)

    # One-way travel time per (route short name, direction): the median over
    # that pair's weekday trips of (last stop arrival - first stop arrival).
    # The delay predictor needs this as a time scale: an actual headway is
    # travel_time / (vehicles currently running that direction), so without a
    # realistic trip duration the "actual headway" is meaningless. Median (not
    # mean) shrugs off the occasional short-turn or malformed trip.
    trip_durations = defaultdict(list)
    for trip_id, (_, first_arrival) in trip_first_arrival.items():
        latest = trip_last_arrival.get(trip_id)
        mapping = trip_to_route.get(trip_id)
        if latest is None or mapping is None:
            continue
        route_id, direction = mapping
        if route_id not in routes:
            continue
        minutes = (parse_seconds(latest[1]) - parse_seconds(first_arrival)) / 60.0
        if minutes <= 0:
            continue
        short_name = routes[route_id][0] or route_id
        dir_int = int(direction) if direction.strip() else 0
        trip_durations[(short_name, dir_int)].append(minutes)

    travel_times = {key: median(vals) for key, vals in trip_durations.items()}
    print(f"computed {len(travel_times)} (route, direction) travel-time entries", flush=True)

    station_ids, feeders = compute_feeder_routes(stops, stop_routes, routes)
    print(f"computed {len(feeders)} feeder-route relationships "
          f"for {len(station_ids)} subway stations (radius {FEEDER_RADIUS_M}m)", flush=True)

    conn = db_connect()
    conn.autocommit = False
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS routes (
              route_id TEXT PRIMARY KEY,
              route_short_name TEXT,
              route_type INTEGER
            );
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS scheduled_headways (
              route_id TEXT NOT NULL,
              hour_of_day INTEGER NOT NULL,
              scheduled_headway_minutes DOUBLE PRECISION NOT NULL,
              PRIMARY KEY (route_id, hour_of_day)
            );
            """
        )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS scheduled_headways_by_direction (
              route_id TEXT NOT NULL,
              direction_id INTEGER NOT NULL,
              hour_of_day INTEGER NOT NULL,
              scheduled_headway_minutes DOUBLE PRECISION NOT NULL,
              PRIMARY KEY (route_id, direction_id, hour_of_day)
            );
            """
        )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS trips (
              trip_id TEXT PRIMARY KEY,
              route_id TEXT NOT NULL,
              direction_id INTEGER
            );
            """
        )
        # Added later; ADD COLUMN IF NOT EXISTS upgrades an existing table in place.
        cur.execute("ALTER TABLE trips ADD COLUMN IF NOT EXISTS shape_id TEXT;")

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS shape_stops (
              shape_id TEXT NOT NULL,
              stop_sequence INTEGER NOT NULL,
              stop_id TEXT NOT NULL,
              PRIMARY KEY (shape_id, stop_sequence)
            );
            """
        )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS route_travel_times (
              route_id TEXT NOT NULL,
              direction_id INTEGER NOT NULL,
              travel_minutes DOUBLE PRECISION NOT NULL,
              PRIMARY KEY (route_id, direction_id)
            );
            """
        )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS station_feeder_routes (
              station_id TEXT NOT NULL,
              station_name TEXT NOT NULL,
              route_id TEXT NOT NULL,
              distance_meters DOUBLE PRECISION NOT NULL,
              PRIMARY KEY (station_id, route_id)
            );
            """
        )

        # DROP rather than IF NOT EXISTS: the schema gained direction_id and
        # this table is loader-owned, full-refresh data anyway.
        cur.execute("DROP TABLE IF EXISTS route_stops;")
        cur.execute(
            """
            CREATE TABLE route_stops (
              route_id TEXT NOT NULL,
              direction_id INTEGER NOT NULL,
              stop_id TEXT NOT NULL,
              stop_name TEXT NOT NULL,
              latitude DOUBLE PRECISION NOT NULL,
              longitude DOUBLE PRECISION NOT NULL,
              stop_sequence INTEGER NOT NULL,
              PRIMARY KEY (route_id, direction_id, stop_id)
            );
            """
        )

        # Full refresh: stale rows from a previous feed version would
        # otherwise linger forever, since we only upsert below.
        cur.execute("DELETE FROM scheduled_headways;")
        cur.execute("DELETE FROM scheduled_headways_by_direction;")
        cur.execute("DELETE FROM shape_stops;")
        cur.execute("DELETE FROM trips;")
        cur.execute("DELETE FROM station_feeder_routes;")
        cur.execute("DELETE FROM route_travel_times;")

        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO route_stops (route_id, direction_id, stop_id, stop_name, latitude, longitude, stop_sequence) "
            "VALUES %s ON CONFLICT (route_id, direction_id, stop_id) DO NOTHING",
            route_stops,
            page_size=5000,
        )

        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO station_feeder_routes (station_id, station_name, route_id, distance_meters) VALUES %s",
            [
                (station_id, name, short_name, round(distance, 1))
                for (station_id, short_name), (name, distance) in feeders.items()
            ],
            page_size=1000,
        )

        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO trips (trip_id, route_id, direction_id, shape_id) VALUES %s "
            "ON CONFLICT (trip_id) DO NOTHING",
            all_trips,
            page_size=5000,
        )

        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO shape_stops (shape_id, stop_sequence, stop_id) VALUES %s "
            "ON CONFLICT (shape_id, stop_sequence) DO NOTHING",
            [
                (shape_id, seq, stop_id)
                for shape_id, seq_stops in shape_stops.items()
                for seq, stop_id in seq_stops
            ],
            page_size=5000,
        )

        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO scheduled_headways_by_direction "
            "(route_id, direction_id, hour_of_day, scheduled_headway_minutes) VALUES %s",
            [
                (route, direction, hour, round(headway, 2))
                for (route, direction, hour), headway in direction_headways.items()
            ],
            page_size=5000,
        )

        psycopg2.extras.execute_values(
            cur,
            "INSERT INTO route_travel_times (route_id, direction_id, travel_minutes) VALUES %s "
            "ON CONFLICT (route_id, direction_id) DO UPDATE SET travel_minutes = EXCLUDED.travel_minutes",
            [
                (route, direction, round(minutes, 2))
                for (route, direction), minutes in travel_times.items()
            ],
            page_size=1000,
        )

        for route_id, (short_name, route_type) in routes.items():
            cur.execute(
                """
                INSERT INTO routes (route_id, route_short_name, route_type)
                VALUES (%s, %s, %s)
                ON CONFLICT (route_id) DO UPDATE
                  SET route_short_name = EXCLUDED.route_short_name,
                      route_type = EXCLUDED.route_type;
                """,
                (route_id, short_name, route_type),
            )

        for (route_id, hour), headway in headways.items():
            cur.execute(
                """
                INSERT INTO scheduled_headways (route_id, hour_of_day, scheduled_headway_minutes)
                VALUES (%s, %s, %s)
                ON CONFLICT (route_id, hour_of_day) DO UPDATE
                  SET scheduled_headway_minutes = EXCLUDED.scheduled_headway_minutes;
                """,
                (route_id, hour, round(headway, 2)),
            )
    conn.close()

    print(f"\nloaded {len(routes)} routes, {len(all_trips)} trips, "
          f"{len(headways)} scheduled headway rows, "
          f"{len(direction_headways)} per-direction headway rows, "
          f"{len(shape_stops)} shape stop patterns, {len(travel_times)} "
          f"travel-time rows, and {len(feeders)} feeder-route rows "
          f"({len(station_ids)} subway stations) into TimescaleDB")

    # Sanity check: feeder routes for Bloor-Yonge
    print("\nBloor-Yonge feeder routes (surface routes within "
          f"{FEEDER_RADIUS_M}m):")
    by_feeders = sorted(
        (short, name, dist)
        for (sid, short), (name, dist) in feeders.items()
        if "bloor-yonge" in name.lower()
    )
    if by_feeders:
        for short, _, dist in by_feeders:
            print(f"  route {short:>4}  nearest stop {dist:.0f}m")
    else:
        print("  (none found — check station identification)")

    # Summary for route 504 (King streetcar)
    print("\nroute 504 (King) scheduled headways by hour:")
    print(f"  {'hour':>4}  {'headway (min)':>13}")
    found = False
    for hour in range(24):
        headway = headways.get(("504", hour))
        if headway is not None:
            print(f"  {hour:>4}  {headway:>13.2f}")
            found = True
    if not found:
        print("  (no headway entries found for route 504)")

    print("\nroute 504 (King) scheduled headways by direction, 08:00 and 17:00:")
    for direction in (0, 1):
        am = direction_headways.get(("504", direction, 8))
        pm = direction_headways.get(("504", direction, 17))
        print(f"  direction {direction}: {am if am is None else round(am, 2)} / "
              f"{pm if pm is None else round(pm, 2)} min")

    print("\nroute 504 (King) one-way travel time by direction:")
    found = False
    for direction in (0, 1):
        tt = travel_times.get(("504", direction))
        if tt is not None:
            print(f"  direction {direction}: {tt:.1f} min")
            found = True
    if not found:
        print("  (no travel-time entries found for route 504)")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001 - one-shot job, fail loudly with a clear message
        print(f"gtfs-loader failed: {exc}", file=sys.stderr)
        sys.exit(1)
