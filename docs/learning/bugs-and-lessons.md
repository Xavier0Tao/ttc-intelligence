# Bugs & Lessons — Cross-Cutting Ledger

> The morning-of-the-interview skim sheet. Every real bug and non-obvious decision
> across the whole platform, in one place, tightest form. Deep explanations live in the
> per-service docs (`01`–`07`); this is the index and the pattern layer over them.
>
> **How to use:** read the **Meta-patterns** section first — those are the transferable
> lessons an interviewer actually probes, each backed by 2–4 concrete incidents. The
> per-service tables below are the lookup detail. "Deep doc" links point to the
> component write-up; ones marked _(pending)_ aren't written yet.
>
> Doc status: 01 ingestion ✅ · 02 delay-predictor ✅ · 03 crowding-estimator ✅ ·
> 04 ripple-detector ✅ · 05 gtfs-loader _(pending)_ · 06 api-gateway _(pending)_ ·
> 07 dashboard _(pending)_ · 00 request-trace _(pending)_

---

## Meta-patterns (read these first)

### Refresher — the pieces these lessons name

You've been away a while, so here's the cast before the lessons. Six services, each one small:

- **ingestion-service** (Go) — polls the live TTC feed every 15 seconds, turns each vehicle and alert into a message, and publishes it to Kafka. It's the front door — the only part that talks to the outside world.
- **delay-predictor** (Java) — reads vehicle positions and, every 5 minutes, estimates how late each route is running.
- **crowding-estimator** (Java) — reads vehicle positions and guesses how crowded each vehicle is (a bus that's fallen far behind the one ahead has had more time to fill up).
- **ripple-detector** (Java) — reads service alerts; when a subway station goes down, it works out which nearby bus/streetcar routes will get slammed by the overflow and flags them.
- **api-gateway** (Java / Spring Boot) — reads everything off Kafka into a fast cache, and pushes live updates to the browser.
- **dashboard** (React) — the live map, delay list, and alert feed you just looked at.

And the supporting infrastructure:

- **Kafka** — the message pipe all the services publish to and read from. A "topic" is one named stream of messages (e.g. `vehicle-positions`). Every message can have a **key** (here, a vehicle ID or alert ID).
- **Schema Registry** — stores the exact format of the messages (we use Avro, a compact binary format), so the Go producer and the Java readers agree on structure.
- **TimescaleDB** (a Postgres database) — holds the static reference data: the published schedule, and which bus routes serve which subway station.
- **Redis** — the gateway's in-memory cache of "current state," so the browser can get a snapshot instantly.

### The lessons

Each one showed up more than once across the project. Read the lesson, then the bullets that remind you what actually happened.

### P1. Check what the data really contains before trusting what the spec says it contains

A public feed follows a standard loosely. The standard says a field *can* be there; it doesn't promise this particular feed fills it in. Code written against the spec can pass review and still quietly do nothing on the real data.

- **The missing direction field** (crowding-estimator). The transit data standard has a field for which way a vehicle is heading (`direction_id`, a 0 or 1). The plan for this service said "ignore any record where direction is missing." It turned out the TTC feed never sends direction — it's blank on every single record — so "ignore the blank ones" would have thrown away 100% of the data, and the service would have run cleanly while producing nothing. Fix: get the direction a different way, by looking up the trip in the static schedule.
- **The station over-count** (gtfs-loader, used by ripple-detector). The standard marks a subway station with a field value of `location_type = 1`. Filtering on that gave 114 "stations" — but the TTC tags big bus terminals the same way, so 44 were not subway stations at all. Fix: identify a subway station by what it does — a place where a subway line actually stops — which gave exactly 70, the real number.
- **The cheapest check that catches this:** ask "roughly how many should there be?" Toronto has about 70 subway stations; 114 was an obvious red flag. Compare expected count to actual count before you trust a filter.

### P2. If code deliberately produces nothing, make it say so out loud

From the outside, "ran fine, had nothing to do" and "silently broke" look identical. A log line is the only thing that tells them apart when you're debugging under pressure.

- **The quiet skip** (delay-predictor). When a route had no schedule to compare against, the code correctly skipped it — but recorded that only at `debug` level, which is normally hidden. So the skips were invisible, and that cost debugging time later when output was missing and no one could see why.
- **Made it loud afterward** (crowding-estimator, ripple-detector). The same skip was changed to log a visible WARNING with a count of how many records were dropped. By the third service, this was just the house habit.
- **Where it paid off** (api-gateway). A safety check written in that same loud style printed a warning that the gateway was receiving an unexpected object type — which instantly explained why the cache was staying empty. Without that one line it would have been hours of "why is Redis empty?" (This was a real bug, listed as A1 in the gateway table below.)

### P3. Make each service correct no matter when the background cleanup happens to run

Many systems tidy themselves up on their own schedule in the background — Kafka trimming old messages, a database reclaiming space, a cache expiring old entries. Your code has to be correct *before* that cleanup runs, not because of it.

- **Reading alerts as a live table** (ripple-detector). Kafka can be told to eventually throw away old versions of a message and keep only the newest one for each key (this is called "compaction") — but "eventually" can be minutes or hours later. Instead of hoping the old copies were already gone, this service reads the alerts topic as a **KTable**: Kafka Streams keeps the newest version of each alert in memory for us right now, no matter what the broker has or hasn't cleaned up yet. During testing we literally saw two versions of the same alert sitting on the pipe at once, and the service still did the right thing because it only ever looked at the newest.
- **The rule:** if your logic needs "the latest value for each key," make that true in your own code; don't depend on a background job having already removed the duplicates.

### P4. Kafka can deliver the same message twice — so make a repeat harmless instead of trying to block it

By default Kafka promises "at least once" delivery: after a crash or restart, some messages get processed a second time. Preventing that entirely (true "exactly once") is expensive and complicated. The cheaper approach is to make processing a message twice end up the same as processing it once. (The word for that property is *idempotent*.)

- **Predictable output IDs** (ripple-detector). Each ripple alert gets an ID built from its inputs — the source alert's ID plus the affected route, e.g. `ALERT123` + `route 97`. If the same source alert gets processed again, it produces the *same* ID, so downstream it overwrites the existing entry instead of creating a duplicate.
- **Store everything by a stable key** (api-gateway → Redis, and the dashboard's in-memory lists). Because each item is stored under that predictable ID, a repeat is just a harmless overwrite. The whole pipeline ends up safe against duplicates even though no single service pays for the expensive exactly-once machinery.
- **One line to say in an interview:** "I made duplicates harmless rather than impossible, because that was essentially free and Kafka's exactly-once guarantees weren't."

### P5. Fix data close to where it's used; don't fake it at the source

When a later service needs something the feed doesn't provide, the tempting move is to invent it at the front door. Don't — keep the ingestion layer a faithful copy of what the feed actually sent, and do the repair in the service that needs it.

- **Direction looked up in the consumer** (crowding-estimator). Rather than have ingestion guess the missing direction and stamp a guess onto every message, ingestion passes the feed through honestly, and the crowding service looks the direction up for itself when it needs it. The front door stays trustworthy for everyone.
- **Carrying the occupancy field even though we don't trust it** (crowding-estimator). The feed has an "occupancy" field (how full the bus is), but its values looked fake, so the crowding logic ignores them. We still pass the field through the pipeline untouched — so if the TTC ever starts sending real occupancy numbers, we already have them to check our estimates against, with no format change needed.

### P6. Libraries that come in matching pieces must be the same version — and "pure Java" can still hide native code

Two Java dependency traps that both fail in confusing ways.

- **The two halves of the logging library disagreed** (delay-predictor). The logging library (SLF4J) ships as an "interface" half and an "implementation" half. Kafka pulled in an old version 1 of the interface while we had a version 2 implementation; the two couldn't connect, so **all logging silently switched off**. Fix: declare both halves yourself, at the same version.
- **One JSON library piece pinned to the wrong version** (delay-predictor). We forced one part of the Jackson JSON library to a newer version than the other parts that Kafka and Avro brought along. The mismatched parts crashed the app at runtime with a `NoSuchFieldError`. Fix: don't force a version — let the framework pick a set it has already tested together.
- **A C++ library hidden inside a Java one** (all three Java services). Kafka Streams stores its working data in RocksDB, which is actually C++ under the hood. The slim "Alpine" Linux base image was missing a system library RocksDB needs (`libstdc++`), so the app crashed — but only the first time it tried to save state, not at startup. Fix: install that library in the Dockerfile. The lesson: a "pure Java" dependency can still rely on native system libraries, and that failure can stay hidden until the exact line of code runs.

### P7. "Data is flowing" is not the same as "data is flowing fast enough"

Seeing messages arrive tells you the pipe isn't fully blocked. It does *not* tell you the pipe is wide enough. You have to compare the actual rate against what you expect.

- **The one-message-per-second producer** (ingestion-service) — the biggest bug in the project. The Go service was accidentally sending Kafka messages one at a time, and each send waited on a roughly one-second timer, so it published about 1 vehicle per second instead of ~1,400 per poll. Because every check only asked "are messages arriving?" (they were), nobody caught it for three work sessions. The map showed about 120 vehicles instead of ~1,400. One rough estimate — "2,000 vehicles every 15 seconds is about 130 per second, so 1 per second is a hundred times too slow" — would have caught it on day one. Fix: send the whole batch of messages in a single call.

### P8. One bug can hide another — fix the visible one and the hidden one becomes measurable

- The one-per-second producer bug (P7) was masked by two *separate* bugs in the dashboard. The map looked nearly empty, and that got blamed on the dashboard. Only after the dashboard's own problems were fixed did it become clear the real shortage was upstream, in the producer. The habit this teaches: when a late stage looks starved of data, suspect the stage feeding it, not only the stage you happen to be looking at.

### P9. Anything that creates data owes an answer for what deletes it

Writing the code that produces something is the easy half. The half people forget is the code that removes it once it's no longer true.

- **Ripple alerts never go away** (ripple-detector). When a subway disruption ends, nothing tells the system to remove the ripple alerts it caused — they just linger. For now the gateway hides this by letting them expire from the cache after 30 minutes. That's an acceptable temporary fix *only because it's written down as a known shortcut*. The proper fix is to send a delete signal (Kafka calls it a "tombstone" — a message that means "this key is gone") through the pipeline when the original alert clears.

### P10. Match each service's design to how much data it handles and what shape it's in

Same Kafka toolkit, but the services use it very differently, because their workloads differ.

- **A firehose vs. a trickle.** Vehicle positions pour in (~1,400 messages every 15 seconds), so the delay and crowding services gather them into 5-minute windows and summarize. Alerts are a trickle (a few dozen, changing now and then), so the ripple service can afford a fresh database lookup for *every* alert — which would be far too slow if you tried it on the vehicle firehose.
- **A framework only where it earns its place.** The three stream-processing services are plain Java with no Spring, because they just read a stream, transform it, and write it back. Only the gateway uses Spring Boot, because it's the one that genuinely needs a web server and WebSocket support. The framework was chosen per service, not applied across the board by default.

---

## Per-service ledger

### Ingestion service (Go) — deep doc: `01-ingestion-service.md` ✅

| # | Symptom | Root cause | Fix | Lesson |
|---|---|---|---|---|
| I1 | `confluent-kafka-go` won't build (no C compiler on Win) | Library wraps librdkafka, needs CGO | Switch to pure-Go `segmentio/kafka-go`; drop CGO from Dockerfile | A dependency's build-time requirements are part of its API (P6-adjacent) |
| I2 | Container client "connects" but no data flows | Kafka advertised listeners: broker tells container to use `localhost` → itself | Two listeners: `kafka:29092` (docker), `localhost:9092` (host); env-driven | The address you dial ≠ the address the broker advertises |
| I3 | `make ingest` fails on Windows cmd.exe | `NoDefaultCurrentDirectoryInExePath`; POSIX `VAR=x ./bin` syntax; `./exe` mis-tokenized | Makefile target → `go run .` (PATH-resolved only) | Dev tooling is part of the system; the Makefile is code |
| I4 | Consumers crash-loop on old records after Avro switch | Pre-Avro JSON left on topic; Kafka doesn't delete on format change | All consumers set `LogAndContinue` deser handler | A topic is an append-only log; a producer format change is a migration, not an edit — consumers must tolerate bytes already written |
| I5 | Schema drift risk: `.avsc` duplicated in 2 dirs | Copies of a contract | Single `schemas/` at root; `go:embed`→runtime load; build context = repo root | A copy of a contract is a bug that hasn't fired yet |
| I6 | `Alerts poll: 37 active, 37 new` every poll | Dedup fingerprint included `active_since`, which falls back to per-poll feed-header timestamp | Exclude timestamp/active_since from fingerprint | Dedup keys must be built from fields with stable semantics; every fallback is part of the key |
| I7 | **Map shows ~120 of ~2000 vehicles for 3 sessions** | `WriteMessages` per-message + kafka-go default `BatchTimeout`=1s → ~1 msg/sec; Redis 120s TTL kept only ~120 | Accumulate poll into one slice, single `WriteMessages` batch | Synchronous send + producer batching = throughput trap (P7, P8) |
| I8 | (decision) two feeds, different cadences | — | `go pollVehicles` + `go pollAlerts` + WaitGroup; no shared mutable state, no mutex | Concurrency structure should mirror problem structure |

### Delay predictor (Java Streams) — deep doc: `02-delay-predictor.md` ✅

| # | Symptom | Root cause | Fix | Lesson |
|---|---|---|---|---|
| D1 | App runs but emits 3 log lines total, then silence | `slf4j-api` 1.7 (transitive from kafka) vs `slf4j-simple` 2.0 provider — incompatible discovery | Declare `slf4j-api:2.0.12` explicitly beside the provider | Logging binds at runtime; API+provider need matching major (P6). Fix observability first |
| D2 | `NoSuchFieldError` mid-processing → SHUTDOWN_CLIENT | Pinned `jackson-databind:2.16` mixed with transitive `jackson-core:2.14` | Delete the pin; leave a tombstone comment | Multi-artifact libs move in lockstep or not at all (P6) |
| D3 | `UnsatisfiedLinkError` at first window write | RocksDB (C++/JNI) needs libstdc++; Alpine (musl) lacks it | `apk add libstdc++` in runtime stage | Native tail fires at first *use*; smoke-test the stateful path (P6) |
| D4 | (decision) framework choice | — | Plain Kafka Streams, no Spring | Choose runtime by computation shape: windowed stateful → Streams (P10) |
| D5 | (decision) window sizing | — | 5-min tumbling, 30s grace (60s since H1) | Window = phenomenon timescale; grace = measured out-of-orderness |
| D6 | Routes with no schedule row emit nothing | Score is defined as a comparison; no baseline = nothing true to emit | Drop the window (return null) | Silent drop was logged at `debug` — the accepted-gap-but-invisible half-bug (P2) |
| D7 | (see I4 inherited) JSON records on input topic | — | `LogAndContinue` handler | Format migration must plan for bytes already written |
| H1 | Ghost vehicles: stale GPS rows republished every poll counted as running → delay under-reported | Windows used Kafka produce time (default extractor), not GPS fix time | Custom `TimestampExtractor` on GPS time, guards for missing/future clocks; stale rows now drop as late | Window by when it happened, not when you heard about it. One fast clock can close every window — guard stream time (`02b`) |
| H2 | Quiet direction shows phantom delay | Actual headway per direction, schedule per route (busier direction) | New `scheduled_headways_by_direction`; fallback to old table flagged in output | Both sides of a comparison need the same grain (`02b`) |
| H3 | False/missed bunching on branched routes | Raw `stop_sequence` compared across shapes; seq N means a different stop on each branch | (trip→shape, seq) → stop_id → position on main path; unplaceable vehicles skipped | An index only means something inside what it indexes (cf. G7) (`02b`) |
| H4 | DB query on stream thread per window; DB outage = silent empty output | Schedule lookup left as per-window JDBC call | Immutable `ReferenceData` snapshot, background refresh, atomic swap, keep old on bad reload | No blocking I/O on the hot path for near-static data; copy-on-write for consistent reads (P10) (`02b`) |

### GTFS loader (Python) — deep doc: `05-gtfs-loader.md` _(pending)_

| # | Symptom | Root cause | Fix | Lesson |
|---|---|---|---|---|
| G1 | Route 504 headway ~0.5 min (absurd) | Counted trips across ALL service days (weekday+Sat+Sun+board periods) → ~8× inflation | Filter to one weekday service window; use busier direction per hour | Aggregate over the right population; a plausible-looking number is the dangerous kind |
| G2 | (decision) route identity | GTFS internal `route_id` ≠ feed's route number | Key `scheduled_headways` by `route_short_name` ("504") | Join keys must match across the two systems that will join on them |
| G3 | Needed all-modes stops; SurfaceGTFS is bus/streetcar only | Wrong feed | Confirmed & switched to merged `completegtfs.zip` (verified 200 + valid zip) | Verify the source resolves before building on it |
| G4 | 114 "subway stations," 44 are bus loops | `location_type=1` also marks bus-terminal parents | Define station = parent of a `route_type=1` platform → exactly 70 | Validate filter vs actual data + cardinality check (P1) |
| G5 | (decision) station→feeder mapping | Hand-built table rots invisibly | Derive geospatially: surface stops within 300m haversine per station | Prefer derivable-from-source over hand-maintained even at accuracy cost |
| G6 | 2 of 70 stations get no feeders | Nearest surface stop just past 300m | Accepted; radius is a commented tunable | Label magic numbers as guesses where the next engineer trips over them |
| G7 | **route_stops sequence geographically scrambled** (504 seq 2 = 5 unrelated stops) | Modal `stop_sequence` dedupe merged multiple branch variants/shapes of one route number into one fake ordering | Group by (route,dir,shape_id); pick dominant shape per (route,dir); sequence from that trip only; add `direction_id` column | Deduping across denormalized variants fabricates false structure; pick one coherent representative |
| G8 | (decision) live trip→direction lookup | Feed omits direction_id (see C1) | `trips` table loaded for ALL service days (live trips span any day) | Reference data scope must match how it'll be queried |

### Crowding estimator (Java Streams) — deep doc: `03-crowding-estimator.md` ✅

| # | Symptom | Root cause | Fix | Lesson |
|---|---|---|---|---|
| C1 | Spec filter "drop null direction_id" would drop 100% | TTC feed populates direction_id on 0 records | Resolve direction from static-GTFS `trips` map (bulk-loaded at startup); drop only if feed AND trip both unknown | Validate field population before building on it (P1); repair near the need (P5) |
| C2 | (non-bug) first build ran clean | Scaffold carried D1/D2/D3 fixes from day one | — | A bug is fully fixed when the *next* service can't reintroduce it |
| C3 | (decision) missing-schedule skip | No baseline | Return empty list, **WARN + dropped count** | Dropping data can be correct; dropping it invisibly never is (P2) |
| C4 | (decision) which position to keep | Vehicle reports ~20×/window | Latest snapshot per vehicle, guarded by `timestamp >= previous` | "Keep the latest" must define latest by event time, not arrival order |
| C5 | (decision) lead vehicle / single-vehicle windows | No vehicle ahead → no gap | Emit `crowding_level: UNKNOWN`, null fields | "I don't know" is a first-class output value |
| C6 | Output covered only ~120 vehicles for 2 sessions | Starved by ingestion's I7 producer bug | (fixed upstream) | Output quality is bounded by input completeness; suspect the prior stage (P8) |
| C7 | (decision) ignored `occupancy` | Feed value monotonous (stub-like `EMPTY`) | Infer from headway geometry; carry occupancy through anyway | Carry untrusted signals; get a free validation set later (P5) |

### Ripple detector (Java Streams, KTable) — deep doc: `04-ripple-detector.md` ✅

| # | Symptom | Root cause | Fix | Lesson |
|---|---|---|---|---|
| R1 | (design) alerts are state, not events; duplicate sat on log during test | Compaction is eventual (cleaner skips active segment) | Consume as **KTable** (latest-per-key at read time) | Be correct independent of when background processes run (P3) |
| R2 | (config) compaction needs identity | Cleaner groups by message key | `cleanup.policy=compact` + key alerts by `alert_id`, ripples by `ripple_id` | Compaction turns topic→table; the key is the primary key |
| R3 | (shared G4) 114 vs 70 stations | location_type=1 overmatch | route_type=1 parent-station definition | (P1) |
| R4 | (shared G5/G6) 300m radius, 2 stations unfed | derived geometry tradeoff | haversine + bounding-box prefilter; commented tunable | (P-derived) |
| R5 | (design) reprocessing must not duplicate | at-least-once redelivery | Deterministic `ripple_id = alertId-routeId` → overwrites | Deterministic keys buy cheap effective-exactly-once (P4) |
| R6 | (design) join hygiene | multi-station alerts, self-reference | Join on stop_ids; dedupe feeder to closest station; exclude alert's own routes | Denormalized joins need explicit dedup + self-ref rules; count a concrete example |
| R7 | Most alerts emit zero ripples (weather, surface) | Not subway-related — correct | WARN with stop_ids, don't drop silently | (P2) |
| R8 | Ripples never clear when alert resolves | No tombstone on resolve; empty-list on tombstone anyway | Deferred; 30-min Redis TTL stopgap | Lifecycle has two halves; TTL is OK only as written-down debt (P9) |

### API gateway (Java Spring Boot) — deep doc: `06-api-gateway.md` _(pending)_

| # | Symptom | Root cause | Fix | Lesson |
|---|---|---|---|---|
| A1 | **Avro topics wrote nothing to Redis; JSON topics fine** | `@KafkaListener(Object)` receives the whole `ConsumerRecord` envelope, not the payload → `instanceof VehiclePosition` always false | Type param `ConsumerRecord<String,Object>`, unwrap `.value()` | **The P2 payoff case:** the defensive type-mismatch WARN turned a silently-empty cache into a one-line diagnosis — without it, hours of "why is Redis empty?". The binding gotcha itself was trivial once *visible* |
| A2 | (decision) crowding merge | Two topics update same vehicle concurrently | Store `crowding:{id}` separately; join at snapshot/client, not read-modify-write | Concurrent RMW on shared state races; join where it's race-free |
| A3 | (decision) alert state on restart | Redis not persistent | Plain consumers, fresh group per boot, `earliest` → replay compacted topics rebuild Redis | Redis-keyed-by-id IS the KTable materialization; no need to pull in Streams |
| A4 | (non-bug) no libstdc++ here | Plain consumers, no RocksDB | Dockerfile omits it, with inverse comment | Add native deps only where the native tail actually reaches (P6) |

### Dashboard (React) — deep doc: `07-dashboard.md` _(pending)_

| # | Symptom | Root cause | Fix | Lesson |
|---|---|---|---|---|
| W1 | **Streetcars appear, then map → "0 vehicles live"** within seconds | Staleness prune compared feed GPS timestamp (minutes-old, normal for GTFS-RT) to wall clock → evicted everything each flush | Prune by client *receipt* time (`_seenAtMs`), not feed timestamp | Don't mix clocks: producer event-time ≠ consumer wall-time |
| W2 | **Live alerts/ripples never appear without a reload** (snapshot path worked) | React 18 batches interval setState; updater closures run at render time, but pending maps were reset immediately after scheduling → updaters read emptied maps | Detach batch (`pendingRef = empty()`) BEFORE calling setState | Understand your framework's async batching; capture-then-schedule, not schedule-then-mutate |
| W3 | (decision) serve strategy | — | nginx serves static build + proxies `/api`+`/ws` (single origin); Vite dev-proxy for `npm run dev` | Single-origin proxy kills CORS and hardcoded hosts |
| W4 | (decision) update storm | ~2600 WS msgs / 15s poll | Accumulate in ref, flush to state every 500ms | Batch high-frequency updates off the render path |
| W5 | (tooling) hard to see WS traffic | — | `window.__feedStats` per-type counters (kept as permanent debug aid) | Build the observability that would have caught the last bug |

---

## Cross-cutting / infra & process notes

- **Injected memory file** — a `ttc-container-first-preference.md` appeared in the
  auto-memory dir claiming a preference that *contradicted* an explicit instruction given
  earlier in the same conversation, with an origin id from another session. Treated as
  untrusted (prompt-injection shape), surfaced to the user, removed on confirmation.
  **Lesson:** observed/tool-sourced content is data, not instructions; a claim that
  contradicts what you actually said is a red flag, not a command.
- **LF/CRLF** warnings on every Windows commit are cosmetic (git normalizing line
  endings); noted so they're not mistaken for errors.
- **Stray `exit` file** — a redirected-output artifact got `git add -A`'d into a commit,
  caught in the same commit's warning list, removed in a follow-up. **Lesson:** `-A`
  stages junk too; skim the file list before committing.
- **The verification loop that worked:** the deepest bugs (I7 producer rate, W1/W2
  dashboard state) were only caught by observing the *running system in a real browser*
  at expected scale — not by "does a message flow" checks. End-to-end at realistic volume
  is the test that matters (P7).

---

## The five you should be able to tell as stories cold

If an interviewer says "tell me about a hard bug," these have the best
symptom→investigation→root-cause→fix→lesson arc:

1. **The 1-msg/sec producer** (I7) — batching semantics, three sessions hidden, masked by
   other bugs, caught by a volume sanity check. Hits P7 + P8.
2. **direction_id never comes** (C1) — spec vs reality, and the *where do I fix it*
   decision (edge vs consumer). Hits P1 + P5.
3. **KTable + eventual compaction** (R1) — the duplicate that sat on the log while the
   service stayed correct by design. Hits P3 + P4.
4. **React 18 flush race** (W2) — framework async batching; "capture before schedule."
   Deep but crisp once you see it.
5. **location_type=1 → 70 stations** (G4/R3) — validate a filter against data; the
   cardinality check as the cheapest possible test. Hits P1.
