# Interview Story Bank — TTC Intelligence Platform

**Purpose:** spoken, first-person interview stories built from this project. This file holds
the *telling*; the facts live in `docs/learning/bugs-and-lessons.md` (the ledger) — each
entry cross-references its ledger ID and code location so any AI (or Tao, the night before
an interview) can verify the details before rehearsing.

**How to use:** rehearse the 60-second version aloud until it is cold. The deep version and
probes are for follow-up questions. Update **Cold status** honestly:
`not drafted → drafted → practiced aloud → can tell cold`.

**Template per entry:** Title · Questions it answers · 60-second version · Deep version ·
Likely follow-up probes · Source pointers · Cold status.

---

## Index

| # | Story | Source | Cold status |
|---|-------|--------|-------------|
| 1 | The 1-msg/sec producer — "flowing" is not "flowing fast enough" | Ledger I7; patterns P7 + P8 | drafted |
| 2 | `direction_id` never comes — spec vs. reality, and where to fix it | Ledger C1; patterns P1 + P5 | not drafted |
| 3 | KTable + eventual compaction — correct no matter when cleanup runs | Ledger R1; patterns P3 + P4 | not drafted |
| 4 | React 18 flush race — "capture before you schedule" | Ledger W2 | not drafted |
| 5 | `location_type=1` → exactly 70 stations — the cardinality check | Ledger G4/R3; pattern P1 | not drafted |
| 6 | Re-keying the stream — the feed's key is not the question's key | `02-delay-predictor.md`; topology filter → selectKey → filter | not drafted |
| 7 | Event-time windows + 60 s grace — GPS time, not arrival time | `02-delay-predictor.md`; AGENTS.md Decisions | not drafted |
| 8 | Aggregate → KTable, suppress → back to stream | `02-delay-predictor.md`; topology lines 201–205 | not drafted |
| 9 | ReferenceData snapshot swap — immutable, atomic, discard-if-incomplete | `02-delay-predictor.md`; `ReferenceData.java` | not drafted |

---

## Story 1 — The 1-msg/sec producer

**Title line:** *"Data is flowing" is not the same as "data is flowing fast enough."*

**Questions it answers:** Tell me about a hard bug · a time something failed at scale ·
how do you debug a performance problem · a mistake you learned from.

### 60-second version

> "My ingestion service polls the TTC's real-time feed every 15 seconds and publishes each
> vehicle to Kafka — about 1,400 vehicles per poll. The code was functionally correct:
> every message was delivered, properly encoded, and it passed casual testing. But the
> live map only ever showed about 120 vehicles instead of ~1,400, and it stayed that way
> for three work sessions because every check I ran just asked 'are messages arriving?' —
> and they were.
>
> When I finally compared the actual rate against the expected rate, the producer was
> publishing about one message per second. I had been calling kafka-go's `WriteMessages`
> once per vehicle, and each call flushes and waits for an acknowledgement — with the
> default batch timeout of one second, that caps you at roughly one message per second.
> Two thousand vehicles at one per second is over half an hour for a poll that repeats
> every 15 seconds.
>
> The fix was to build the whole poll's messages in a slice first, then send them in a
> single batched `WriteMessages` call. Poll time dropped from half an hour to seconds.
> I factored it into a shared helper so both pollers use the batched path, and the rule
> I took from it is: verify at realistic volume — a rate check on day one would have
> caught it immediately."

### Deep version (for follow-ups)

- **Symptom chain:** dashboard map showed ~120 of ~1,400 vehicles. The number 120 is
  itself a clue: the gateway caches vehicles in Redis with a 120-second TTL, so at
  1 msg/sec only the most recent ~120 vehicles were ever alive in the cache at once
  (120 s × 1 msg/s ≈ 120). The cache was faithfully showing exactly what the producer
  was feeding it.
- **Why it hid for three sessions (P8 — one bug can hide another):** two separate
  dashboard bugs made the map look broken for its own reasons, so the sparse map was
  blamed on the dashboard. Only after those were fixed did it become measurable that
  the real shortage was upstream, in the producer.
- **Investigation:** staged timing — fetching the feed was fast, Avro encoding was
  fast, the publish step dominated. The broker and network were innocent; the cost was
  per-call, in the client library's flush semantics.
- **Root cause:** kafka-go's `Writer` batches *within* a `WriteMessages` call, never
  across calls. Per-message calls = per-message flush + ack wait (~1 s each,
  `BatchTimeout` default). Throughput ceiling = 1 / per-call latency ≈ 1 msg/s,
  regardless of broker capacity.
- **Fix:** accumulate the poll into one `[]kafka.Message`, one `WriteMessages` call
  via `produceBatch` (30 s context deadline for the whole batch, empty-batch early
  return). Shared by the vehicle and alert pollers.
- **Prevention, all visible in the repo:** the code comment at the call site explaining
  *why* it must be one call; the AGENTS.md convention "Verify at realistic volume:
  ~1,400–2,000 vehicles per 15 s poll — 'messages are flowing' is not enough"; the
  Decisions log entry recording the batching rule.
- **The general class:** per-item calls to an API designed for batches — the same
  shape as the N+1 query problem, or fsync-per-line file writes. Check where a
  library's batch/flush boundary actually is instead of assuming it batches for you.

### Likely follow-up probes

- *"Why didn't your tests catch it?"* — Functional tests used a handful of vehicles;
  at 10 messages the bug costs 10 seconds and looks like startup noise. It only
  exists at production volume, which is why the project rule is now to verify at
  realistic volume end-to-end.
- *"How did you know it was the producer and not the broker/consumer?"* — Staged
  timing of one poll (fetch / encode / publish), plus the arithmetic: observed rate
  ≈ 1 msg/s matched the per-call timeout almost exactly.
- *"Couldn't you just lower the batch timeout or send asynchronously?"* — Those
  shrink the per-call cost but keep 2,000 broker round-trips and lose the clean
  one-ack-per-poll error semantics. One batched call lets the client group by
  partition and ack once — fewer round-trips *and* simpler failure handling.
- *"What was the user-visible impact before the fix?"* — The map showed ~120 of
  ~1,400 vehicles, and positions were up to half an hour stale by the time a poll
  finished — downstream delay predictions were computed from history, not live data.

### Source pointers

- Ledger: `docs/learning/bugs-and-lessons.md` — pattern **P7** (headline example),
  pattern **P8** (masking), ledger row **I7**.
- Code: `ingestion-service/main.go` — `pollAndPublishVehicles` (accumulate-then-send,
  with the explanatory comment) and `produceBatch` (single `WriteMessages`, 30 s ctx).
- Decision: `AGENTS.md` → Decisions — "Ingestion publishes each poll as one batch
  `WriteMessages` call · per-message sends capped throughput at ~1 msg/s."

**Cold status:** drafted (not yet practiced aloud)
