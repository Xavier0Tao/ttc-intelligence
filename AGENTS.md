# AGENTS.md — shared project memory for every AI working on this repo

This is the **single source of truth** for project context across AI tools (Claude Code,
Claude, Gemini, Codex, Muse, …). Any AI's built-in memory is secondary: if it disagrees
with this file, this file wins.

**Protocol for every AI session**
1. **Start:** read this whole file before doing anything. For deeper context on a service,
   read its doc in `docs/learning/` (index + every past bug: `docs/learning/bugs-and-lessons.md`).
2. **End:** update **Current status** (overwrite), append to **Decisions** if you made one
   (with the *why*), add **one line** to **Session log**. Don't rewrite other sections
   unless Tao asks. Keep entries short — this file must stay skimmable.
3. Never undo something listed under **Decisions** without asking Tao first.

---

## Goal / scope
Real-time transit intelligence platform for the TTC: live GTFS-RT vehicle positions and
service alerts → Kafka → Kafka Streams microservices → Redis/TimescaleDB → live React map.
Portfolio project aimed at Kafka/stream-processing employers (e.g. Confluent), so
**correct, explainable Kafka patterns matter more than feature count.**

## Architecture (one-screen version; full detail in `README.md`)
| Component | Stack | Reads → Writes |
|---|---|---|
| `ingestion-service` | Go, `segmentio/kafka-go` | TTC GTFS-RT (15s poll) → `vehicle-positions`, `service-alerts` (Avro) |
| `gtfs-loader` | Python, one-shot | static merged GTFS → TimescaleDB reference tables |
| `delay-predictor` | Java, Kafka Streams | `vehicle-positions` → `delay-predictions` (5-min tumbling windows) |
| `crowding-estimator` | Java, Kafka Streams | `vehicle-positions` → `crowding-estimates` |
| `ripple-detector` | Java, Kafka Streams (KTable) | `service-alerts` → `ripple-alerts` |
| `api-gateway` | Java, Spring Boot | all output topics → Redis; REST + WebSocket `/ws/live` |
| `dashboard` | React + Vite + Leaflet, nginx | gateway (nginx proxies `/api`, `/ws`) |

Infra (docker-compose): Zookeeper, Kafka (`kafka:29092` in Docker, `localhost:9092` on host),
Schema Registry `:8081`, Redis, TimescaleDB. Gateway `:8080`, dashboard `:3000`.

## Conventions (follow these)
- **Schemas:** Avro, Confluent wire format. The only copies live in `schemas/`. Java services
  generate classes from `../schemas` via `avro-maven-plugin`; Go loads them at runtime.
  Never duplicate an `.avsc`. Schema changes must be backward-compatible.
- **Stream processors are plain Java + Maven, no Spring.** Only `api-gateway` uses Spring Boot.
- **Logging:** a deliberate drop/skip logs at **WARN with a count**, never silently or at debug.
- **Idempotency over exactly-once:** output keys are deterministic (e.g. `ripple_id = alertId-routeId`)
  so redelivery overwrites instead of duplicating.
- **Event time, not arrival time:** windowing uses GPS fix time (custom `TimestampExtractor`).
- **Repair data where it's consumed, not in ingestion.** Ingestion passes the feed through faithfully.
- **Known TTC feed quirks:** `direction_id` is never populated (resolve via `trips` table);
  `occupancy` is stub-like (carried through, ignored); subway station = parent of a
  `route_type=1` platform (exactly 70), *not* `location_type=1`.
- **Java deps:** keep `slf4j-api` and its provider on the same major; don't pin single
  Jackson artifacts; Alpine runtime images for Streams services need `apk add libstdc++` (RocksDB).
- **All consumers** use the `LogAndContinue` deserialization handler (old JSON records may exist on topics).
- **Dev env:** Tao works on Windows (Git Bash / cmd). Keep Makefile targets Windows-safe
  (no POSIX `VAR=x ./bin` syntax). LF/CRLF warnings are cosmetic.
- **Git:** skim the file list before committing (`git add -A` has committed junk before).
  Feature work goes on a branch + PR.

## How to run / verify
- `make up` / `make down` / `make status` / `make logs-<service>`
- `make load-gtfs` — refresh static schedule; `make inject-alert` — demo NO_SERVICE alert
- `make kafka-read[-delays|-crowding|-alerts|-ripple]`, `make api-test`
- Java: `cd <service> && mvn clean package` (tests: `mvn test`; only `delay-predictor` has tests so far)
- Dashboard: `cd dashboard && npm run lint && npm test` (ESLint + Vitest/RTL; feed state logic lives in pure `src/feedState.js`)
- CI: `.github/workflows/ci.yml` runs `mvn verify` per Java module (Java 17 matrix) and `go vet/build/test` for ingestion on every PR and push to main, plus `npm ci`, `npm run lint`, `npm test` and `npm run build` for the dashboard (lockfile committed).
- **Verify at realistic volume:** ~1,400–2,000 vehicles per 15s poll. "Messages are flowing"
  is not enough — check the rate and the vehicle count on the map.

## Decisions (append-only; date · what · why)
- Kafka Streams over Spark/Flink for processing · self-contained, no external cluster, shows windowing/joins/state.
- `segmentio/kafka-go` over `confluent-kafka-go` · the latter needs CGO, which broke Windows builds.
- Ingestion publishes each poll as **one batch** `WriteMessages` call · per-message sends capped throughput at ~1 msg/s.
- `service-alerts`/`ripple-alerts` are compacted topics, read as a **KTable** · correctness must not depend on when compaction runs.
- Feeder routes derived geospatially (stops within 300 m haversine of a station) · derivable beats hand-maintained; 2 of 70 stations get no feeders (accepted, radius is a commented tunable).
- Delay predictor: 5-min tumbling windows, 60s grace; reference data held in memory with background refresh · no blocking DB I/O on the stream thread.
- Gateway stores crowding as separate `crowding:{id}` keys, joined at read time · avoids read-modify-write races.
- Gateway rebuilds Redis on boot by replaying compacted topics from `earliest` with a fresh group · Redis isn't persistent.
- Dashboard prunes stale vehicles by client receipt time, not feed timestamp · feed GPS timestamps are normally minutes old.
- 2026-12-17 · CI builds each Maven module standalone (matrix), full checkout · no root pom, and modules read `../schemas`.
- 2026-12-02 · `AGENTS.md` is the shared AI memory; `CLAUDE.md` just imports it · one file for every tool; no symlink (unreliable on Windows git).

## Current status (overwrite this section each session)
_As of 2026-12-17 (last merged: PR #3 GitHub Actions CI, PR #4 dashboard lint + tests; main CI green on all 6 jobs)._
- All six services run end-to-end via `make up`; dashboard shows live vehicles, delays, alerts, ripples.
- Delay predictor hardened: event-time extractor, per-direction schedules, branch-aware bunching, cached reference data; has unit + topology tests.
- Learning docs written: 01–04, 02b, bugs-and-lessons, story-bank (interview stories). Pending: 00 request-trace (draft exists), 05 gtfs-loader, 06 api-gateway, 07 dashboard.

## Open items / known debt
- **Ripple alerts never retract** when the source alert clears — needs tombstones through the pipeline. Stopgap: 30-min Redis TTL.
- **README is partly stale:** the "Processing services and API gateway" and "Dashboard" sections still say "stubs" / "not yet scaffolded".
- No tests yet for crowding-estimator, ripple-detector, api-gateway. Dashboard has lint + a few focused tests.
- `k8s/` manifests not written (planned after Compose is stable).
- Open question: whether to migrate processing from Kafka Streams to Flink.

## Session log (append-only, one line each: date · tool · what)
- 2026-11-29 · Claude Code · delay-predictor hardening (H1–H4) merged as PR #1.
- 2026-12-02 · Claude (chat) · created AGENTS.md + CLAUDE.md as shared AI memory.
- 2026-12-16 · Claude Code · imported story-bank.md into docs/learning; reframed I4/A1 ledger lessons.
- 2026-12-17 · Claude Code · added GitHub Actions CI (4 Java modules + Go); removed stale HANDOFF.md; committed dashboard lockfile + CI build job.
- 2026-12-17 · Claude Code · dashboard ESLint + Vitest tests (feed state, DelayPanel), wired into CI.
- 2026-12-17 · Claude Code · merged PRs #3 and #4; fixed stale CI line in AGENTS.md.
