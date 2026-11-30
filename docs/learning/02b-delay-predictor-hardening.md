# 02b — Delay Predictor Hardening: Event Time, Per-Direction Schedules, Branches, Caching

> Follow-up to `02-delay-predictor.md` and commit `c8fe80b` (the travel-time / per-direction
> rework). That commit got the headway model right. This one fixes four places
> where the model was fed the wrong inputs. Each section is written to be told
> out loud: **what was wrong → why it mattered → what changed → what you'd say if pushed.**

---

## TL;DR (the 30-second version)

| # | Problem | Fix | One-line lesson |
|---|---------|-----|-----------------|
| H1 | Windows used Kafka produce time, so stale GPS rows republished every 15s counted as "running" vehicles | Custom `TimestampExtractor` that windows by the GPS fix time, with guards for missing and future timestamps; grace 30s → 60s | Window by when it happened, not when you heard about it |
| H2 | Actual headway was per direction but the schedule was per route (busier direction) | Loader writes `scheduled_headways_by_direction`; predictor compares like with like, falls back to the old table and says so in the output | Both sides of a comparison need the same grain |
| H3 | Bunching compared raw `stop_sequence` across branches, where seq 20 on one branch ≠ seq 20 on another | Translate (trip → shape, stop_sequence) → real `stop_id` → position on the route's main path; vehicles off the main path are skipped, not guessed | An index is only meaningful inside the thing it indexes |
| H4 | Scheduled headway was a DB query on the stream thread, once per route-direction per window | All reference data loaded into an immutable snapshot; refreshed every 6h in the background and swapped in atomically | Don't do blocking I/O on the hot path for data that changes twice a year |

Tests: the service had none. It now has 15 (`mvn test`), including a
`TopologyTestDriver` test that runs the real topology. If you take the event-time
extractor out, that test fails.

---

## H1. Event time: a custom `TimestampExtractor`

### What was wrong
Kafka Streams decides which window a record belongs to by asking a
`TimestampExtractor`. The default one reads the **Kafka record timestamp**,
which the Go producer stamps at **produce time** (when the poller sent it), not
when the bus was actually at that spot.

The GTFS-RT feed is a snapshot of *every vehicle the system knows about*, and
the poller republishes the whole thing every 15 seconds. A bus whose GPS last
reported 12 minutes ago (out of service, dead modem, parked at the garage but
still assigned) shows up in every poll with the same old `timestamp`. Under
produce time, each of those copies lands in the *current* window, so the bus
counts as running.

### Why it mattered
Actual headway is `travel_time / vehicles_running`. Ghost vehicles inflate the
denominator, which shrinks the actual headway and hides delay. That's the wrong
direction for a delay detector: it under-reports exactly when service is
falling apart (vehicles going out of service).

Second effect: `hour_of_day` for the schedule lookup came from produce time.
If the consumer was behind (restart, rebalance, replay), a window could be
scored against the wrong hour's schedule.

### What changed
`VehiclePositionTimestampExtractor` returns the GPS fix time (`timestamp × 1000`,
since GTFS-RT uses POSIX seconds) and is attached to the source with
`Consumed.with(...).withTimestampExtractor(...)`. A stale row now belongs to the
window when the fix was taken. Once that window has closed (stream time past
its end + grace), Kafka Streams drops it as late. So **only vehicles that
reported during the window are counted.**

Two guards:
1. **Missing/zero GPS time** → use the Kafka timestamp. Better a slightly wrong
   window than a record at 1970.
2. **GPS time more than 60s ahead of produce time** → use the Kafka timestamp.
   This one matters more than it looks. *Stream time* is the highest timestamp seen
   on a partition, and it's what closes windows. One vehicle with a clock an hour
   fast would push stream time an hour ahead, close every open window at once,
   and every honest record after it would be dropped as "late".

Also accepts a value that's already in milliseconds (anything ≥ 1e11) without
multiplying again. That's cheap insurance if the producer ever changes units.

**Grace went from 30s to 60s.** With event time, out-of-orderness is real:
vehicles report every ~20-30s and we poll every 15s, so a fix can arrive ~45s
after it was taken, while a fresher fix from another vehicle has already moved
stream time forward. 30s would drop some legitimate fixes near window
boundaries. The cost is that results come out 30s later (window end + 60s).

### Why only on the source?
The `groupByKey` after `selectKey` writes to an internal repartition topic. Kafka
Streams writes the *extracted* timestamp onto those records, so the event time
flows through without a second extractor.

### If pushed
- *"Why not just filter out stale records by age?"* That's a second, hand-rolled
  definition of lateness next to the one Streams already has. Event time plus
  grace *is* the staleness filter, and it's the same rule the windowing uses, so
  the two can't disagree.
- *"What about a partition that goes quiet overnight?"* Windows close when
  stream time advances, and stream time only advances when records arrive. A
  quiet partition holds its last window open until the next record. That was true
  before this change too. The feed never fully stops, so in practice it's a few
  seconds. A wall-clock punctuator could force it if it ever mattered.
- *"How do you know records are being dropped?"* Kafka Streams exposes a
  `dropped-records` task metric. That's the number to watch.

---

## H2. Per-direction scheduled headway

### What was wrong
`c8fe80b` made *actual* headway per direction (key `route:direction`). The
*scheduled* headway still came from `scheduled_headways(route_id, hour)`, which
the loader computed as **the busier direction's** trips per hour. So direction 0
was being compared against direction 1's schedule whenever direction 1 was
busier.

### Why it mattered
TTC service is often lopsided: peak-direction express trips, short turns that
only run one way, routes where the AM peak is heavier inbound. Example from the
smoke test: 5 trips/hour one way (12 min headway), 2 trips/hour the other (30 min).
The old code expected 12 min in both directions, so the quiet direction would
show **+18 minutes of "delay"** while running exactly on schedule.

A delay score is `actual − scheduled`. If the two sides are measured at
different grains, the score is noise.

### What changed
- **gtfs-loader** writes a new table `scheduled_headways_by_direction(route_id,
  direction_id, hour_of_day, scheduled_headway_minutes)`, computed from the same
  trips-per-hour counts it already had, just without collapsing to the max.
- The old `scheduled_headways` table is **kept**: the crowding estimator reads
  it, and the predictor uses it as a fallback.
- The predictor prefers the per-direction row, falls back to the route row, and
  emits `scheduled_headway_source: "direction" | "route_fallback"` so a consumer
  can tell which one it got. It also logs a warning at startup if the
  per-direction table is empty (i.e. you haven't re-run `make load-gtfs`).

### If pushed
- *"Why a new table instead of adding a column?"* Changing the primary key of
  `scheduled_headways` would silently break the crowding estimator's query (it
  would get two rows and take whichever came first). A new table is an additive
  change that nothing can trip over.
- *"Why fall back instead of skipping?"* So deploying the predictor before
  re-running the loader degrades to the old behaviour instead of going silent.
  The output field makes the fallback visible. No silent half-answers (see P2 in
  the ledger).
- *Known approximation:* a trip is counted in the hour it **departs its first
  stop**. A vehicle mid-route at 08:05 may have left at 07:30. For a 5-minute
  window this is a smoothing error, not a bias, and it's the same convention on
  both sides.

---

## H3. Bunching on branched routes

### What was wrong
Bunching took every vehicle's `current_stop_sequence`, sorted them, and looked
at the gaps. But `stop_sequence` is **an index into one trip's stop list**.
Routes like 52 Lawrence West have several branches under one route number, plus
short turns. Each is a different GTFS *shape* with its own numbering:

```
shape A (main):  T0 T1 ... T9  T10 ... T29          seq 1..30
shape C (joins): C1..C5 then T10 ... T29            seq 1..25
```

A bus on A at seq 10 is at **T9**. A bus on C at seq 10 is at **T14**. The old
code saw "10 and 10, gap 0" and flagged bunching on two buses five stops apart.
It could also miss real bunching, when two buses at the same physical stop had
different sequence numbers.

The minutes conversion had the same problem: it divided by the stop count of
the *dominant* shape while mixing sequence numbers from all shapes. And it had
an off-by-one: `n` stops have `n − 1` gaps between them, so minutes-per-stop is
`travel / (n − 1)`, not `travel / n`.

### What changed
Put every vehicle on **one shared ruler**, the route's main path (`route_stops`,
which the loader already builds from the most frequent shape):

1. Loader adds `shape_id` to `trips` and writes `shape_stops(shape_id,
   stop_sequence, stop_id)` from one representative trip per shape.
2. The window store now keeps each vehicle's `trip_id` next to its stop sequence.
3. At window close: `trip → shape`, `(shape, seq) → stop_id`, `stop_id →
   position on main path`.
4. Bunching runs on those positions (logic moved into `BunchingDetector`, a
   pure function with unit tests).

A vehicle on a stretch the main path doesn't cover (a branch tail, or before a
short-turn joins) **can't be placed, so it's skipped for bunching**. It still
counts towards headway. The output reports `bunching_vehicle_count` next to
`vehicle_count` so you can see how many were placed.

### If pushed
- *"Why not compute bunching per shape?"* Riders on the shared trunk don't care
  which branch the bus is going to. Two buses nose-to-tail on Lawrence are
  bunched even if one goes to the airport and one doesn't. Per-shape would miss
  exactly the case that matters.
- *"Why not use lat/lon distance?"* Straight-line distance lies on routes that
  loop or run parallel streets, and it doesn't tell you order along the route.
  Stops along the route are the natural 1-D coordinate. Projecting GPS onto the
  shape polyline would be more precise, and that's the next step if needed.
- *"What if two trips with the same shape number their stops differently?"* In
  GTFS a shape is the path, not the stop pattern, so this is possible in theory.
  In the TTC feed, trips sharing a shape share a stop pattern. If that ever
  breaks, the symptom is a vehicle placed at the wrong stop, so the fix would be
  keying `shape_stops` by stop-pattern hash instead of `shape_id`.
- *Old state:* snapshots already in the window store have no `trip_id`. They
  deserialize with `tripId = null`, get skipped for bunching, and age out in 5
  minutes. No migration needed.

---

## H4. Reference data in memory, refreshed in the background

### What was wrong
`getScheduledHeadway(route, hour)` ran a SQL query **inside `toPrediction`**, on
the Kafka Streams thread, once per route-direction per window. Every 5 minutes,
hundreds of windows close together, so that's hundreds of sequential round-trips
on a 2-connection pool.

### Why it mattered
- **Blocking the stream thread.** While it waits on Postgres, that thread
  processes no records for *any* of its partitions. A slow DB becomes consumer
  lag. If it's slow enough to exceed `max.poll.interval.ms`, the consumer is kicked
  out of the group and you get a rebalance storm.
- **Silent failure.** If the DB was down, every lookup returned empty, every
  window was dropped at `debug` level, and the service looked healthy while
  emitting nothing.
- **Inconsistent with itself.** The other three reference tables were already
  loaded once at startup. The schedule is just as static: it changes when the
  TTC publishes a new board period.

### What changed
- `TimescaleDBClient.loadReferenceData()` reads all seven reference tables into
  one immutable `ReferenceData` snapshot (a Java `record` of unmodifiable maps).
  Each table loads independently, so one missing table doesn't take the rest
  down.
- The app holds it in an `AtomicReference<ReferenceData>`. The topology gets a
  `Supplier<ReferenceData>` (`reference::get`), so every lookup reads the current
  snapshot.
- A single-thread `ScheduledExecutorService` reloads it every 6h
  (`REFERENCE_REFRESH_MINUTES`) and swaps it in with one `set()`. If the reload
  comes back unusable (DB down mid-reload), it **keeps the old snapshot**. The task
  catches everything, because an exception escaping a scheduled task silently
  cancels all future runs.
- Direction is now resolved **once** per record (`selectKey`) instead of twice
  (filter + groupBy). Otherwise a refresh landing between the two calls could
  produce a `"504:null"` key.

### If pushed
- *"Why immutable snapshot + atomic swap instead of a `ConcurrentHashMap` you
  update in place?"* In-place updates mean a window scored mid-refresh could see
  half old schedule and half new. Swapping a whole immutable object means every
  reader sees one consistent version, with no locks on the read path. It's the
  copy-on-write pattern.
- *"Why not a GlobalKTable fed from the DB via a CDC connector?"* That's the
  "Kafka-native" answer and it's right at scale. Here the data is ~200k small
  rows that change a few times a year, and there's no Connect cluster in the
  stack. A timed reload is the simplest thing that's correct. I'd move to a
  GlobalKTable if the schedule changed often or several services needed it.
- *"Memory?"* About 200k trip entries (×2 maps) plus a few hundred thousand
  shape-stop entries, so tens of MB. Fine for a JVM service.
- *"Why is `buildTopology` taking a `Serde` now?"* So tests can pass a plain
  Avro serde without a Schema Registry. That's what makes the `TopologyTestDriver`
  test possible.

---

## What to run after pulling this

1. `make load-gtfs`: creates `scheduled_headways_by_direction` and
   `shape_stops`, and adds `trips.shape_id`. It's safe to re-run. Until you do,
   the predictor falls back to route-level schedules and skips bunching.
2. Rebuild delay-predictor. The application id is unchanged
   (`delay-predictor-v2`), so it resumes from its committed offsets. The
   repartition topic, window store and suppression buffer now have explicit
   names (`vehicles-by-route-direction`, `vehicles-per-window`,
   `until-window-closes`) instead of auto-generated ones, so this one deploy
   starts them fresh: the window open at deploy time is lost, and the old
   auto-named internal topics are left behind (safe to delete). Future topology
   edits won't rename them again.
3. `cd delay-predictor && mvn test` runs the 15 tests.

## Output fields added
`scheduled_headway_source` (`"direction"` / `"route_fallback"`) and
`bunching_vehicle_count`. Existing fields are unchanged, so the dashboard needs
no changes.
