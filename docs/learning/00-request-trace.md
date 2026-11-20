# 00 — Request Trace: One Vehicle Position, End to End

> **This is a worksheet, not a finished doc.** You're going to write the trace yourself,
> because the act of opening each file and answering the questions is what makes the
> codebase stick. Each stop below gives you:
> - **Open:** the exact file + function to read.
> - **Anchor:** one sentence so you know what you're looking at before you dive in.
> - **Answer in your words:** the questions your writeup must cover. Delete the questions
>   as you replace them with prose.
>
> Rules for yourself: quote a *real* line of code in each stop (file:line), and write like
> you're explaining it out loud to an interviewer. If you can't answer a question from the
> code, write "❓ don't understand yet" and move on — that list is your study queue.

---

## What we're tracing

A single bus reports its GPS position to the TTC. We follow that one data point from the
TTC's servers all the way to a moving dot on the dashboard map. Every service it passes
through, in order.

**The four layers it crosses** (keep this map in your head):

1. **Ingest** — `ingestion-service` (Go) gets it into Kafka.
2. **Process** — `delay-predictor` + `crowding-estimator` (Java) read it and compute something.
3. **Serve** — `api-gateway` (Spring Boot) + Redis cache it and expose it.
4. **Show** — `dashboard` (React) draws it.

> Write a 3–4 sentence overview here in your own words once you've finished all the stops.
> (Write this LAST — it's the elevator pitch, and you'll only nail it after you understand the parts.)
>
> _YOUR OVERVIEW:_

---

## Stop 1 — The source: the TTC feed

**Open:** `ingestion-service/main.go` → `fetchFeed()` (line 420) and `pollAndPublishVehicles()` (line 103).

**Anchor:** The TTC publishes vehicle positions as a **GTFS-Realtime** feed — a binary
**protobuf** payload fetched over HTTP, not JSON. The ingestion service polls it on a timer.

**Answer in your words:**
- What format does the feed arrive in, and why isn't it JSON? (what is protobuf / GTFS-RT?)
- Is this push or pull? How often, and where's the loop that does it? (look at `pollVehicles`, line 91)
- What does one entry in the feed represent?

_YOUR WRITEUP:_
- The feed arrives in protobuff. The feed is GTFS-RT(General Transit Feed Specification - Real time). It's in protobuff because it's the standard of google chrome(?not sure). It's a binary format. It's not JSON because JSON is big in size, it's more readable to human but takes up too much space in data transfer.
- It is a pull, because I see the client.GET() it's probably an HTTP client and calls the HTTP get method. I can not tell where the loop is, because I am not very familiar with GO's async syntax, like defer, for range, etc. But I have a feeling that's where the loop is, it's like an infinite polling that occurs every "PollInterval" which is set to 15 seconds.
- The entry in the feed represent vehicle positions? Not sure, cuz I have not actually seen the response body. But I know one entry has vehicle id, coordinates(?) something like those. 
---

## Stop 2 — Ingestion: protobuf → Avro → Kafka

**Open:** `ingestion-service/main.go` → `vehicleToAvroNative()` (140), `encodeConfluentAvro()` (408),
`produceBatch()` (347).

**Anchor:** Ingestion converts each protobuf vehicle into an **Avro** record, tags it with a
schema ID, and produces *all vehicles from one poll in a single batched write* to Kafka.

**Answer in your words:**
- Why re-encode from protobuf into Avro at all? (hint: what do the *downstream* Java services expect?)
- What is the "Confluent wire format"? Look at `encodeConfluentAvro` — what are the first 5 bytes
  of every message and why? (magic byte + schema ID)
- `produceBatch` sends the whole poll in one `WriteMessages` call. **This is a real bug we fixed** —
  find it in the bug ledger (I1, the "1 message/sec" bug). In one sentence: what went wrong when it
  produced one message at a time?
- Two goroutines run here: `pollVehicles` and `pollAlerts`. Why two? (foreshadows Stop 9.)

_YOUR WRITEUP:_
- Honestly this got me. I think it's because I am using Kafka which supports Avro natively? And the Java micro services uses Avro deserializer?
- It's the 0x00 + schema Id but idk what a schema id is. Confusing to me
- From my understanding, the ingestion service polls the feed on an interval of 15 seconds, and the pollandpublish function only trigger every 15 seconds. So if the ingestion service only emits one entry at a time, that would be one vehicle position every 15 seconds.
- pollVehicles has a static interval of 15 seconds and is predictable. Alerts happen without predictable intervals and is less often, so the interval for poll alerts are 30 seconds.


---

## Stop 3 — The topic: `vehicle-positions`

**Open:** `docker-compose.yml` → `kafka-init` service (lines 82–89). Also note `KAFKA_ADVERTISED_LISTENERS` (line 30).

**Anchor:** The message now lives on a Kafka **topic** called `vehicle-positions`, split into
**3 partitions**, keyed by vehicle ID. This is the hand-off point — ingestion is done, nothing
downstream can see the TTC feed directly anymore.

**Answer in your words:**
- What is a topic? What is a partition, and why 3 of them here? (throughput / parallelism)
- The message is keyed by vehicle ID. What does the key control? (which partition it lands on,
  and therefore ordering)
- Why does `vehicle-positions` use the default delete policy, but `service-alerts` is **compacted**?
  (you'll answer the compaction half properly in Stop 9 — just note the difference now.)
- Bonus: `KAFKA_ADVERTISED_LISTENERS` has two entries (`kafka:29092` and `localhost:9092`). From
  the bug ledger, why? (containers vs. your laptop.)

_YOUR WRITEUP:_
- A topic is a collection of events of a certain theme in kafka. A partition is a part of a topic, and only one consumer can work on it at a time. There are 3 of them because the throughput of this topic is big, ~1444 vehicles per 15s poll. Having 3 partitions allows up to 3 consumers process the topic in parrallel.
- The key controls which partition the message lands on, because the distribution is hashed by Message key.
- Because the vehicle positions record the change log of vehicles, while only the latest alert is needed. 
- The first port number is for containers, the second is for my windows to the docker runnning on that port. kafka is the container name used to communicate with other containers, and it is used to tell the consumer to talk to this port for next query. (Not sure about this point, reinforce this point with more details for me)
---

## Stop 4 — Processing: `delay-predictor` reads the topic

**Open:** `delay-predictor/src/main/java/com/ttcintelligence/delaypredictor/DelayPredictorApp.java`
→ `buildTopology()`, then `toPrediction()` and `detectBunching()`, and `resolveDirection()`.
Plus `TimescaleDBClient.java` → `getScheduledHeadway()`, `loadRouteTravelTimes()`,
`loadRouteStopCounts()`. The travel-time numbers come from `gtfs-loader/main.py` (the
`route_travel_times` table).

**Anchor:** This is a **Kafka Streams** app. It reads `vehicle-positions`, groups vehicles by
**route *and* direction**, collects a per-vehicle snapshot (`stopSequence`, `timestamp`) into
**5-minute tumbling windows**, and when a window closes it estimates the route's **actual headway**
and compares it to the scheduled headway to produce a delay score. It emits one record per
route+direction, keyed `"{routeId}:{directionId}"`.

The headway estimate is the heart of it:

> **actual headway = one-way travel time ÷ vehicles currently running that direction**

Intuition: a ~40-minute route run by 8 vehicles means they're ~5 min apart; if service thins to 4
vehicles the gap doubles to ~10 min — a real, detectable delay. The travel time is the route's
median one-way trip duration, precomputed by the loader; the vehicle count is how many distinct
vehicles the window saw in that direction.

**Answer in your words:**
- What is Kafka Streams doing that a plain consumer wouldn't? (stateful windowing, not just reading)
- Walk the topology: `stream → filter → groupBy(route:direction) → windowedBy(5 min) →
  aggregate(map of vehicle → snapshot) → suppress(untilWindowCloses) → toPrediction`. What does each
  stage do? What does `suppress` buy you? (one result when the window closes, not a running update per message)
- What is a "tumbling window" and why 5 minutes? What's the 30-second grace period for? (`WINDOW_GRACE`)
- **The two reference numbers:** where does *scheduled* headway come from, and where does the
  *travel time* come from? (both are DB joins against tables the `gtfs-loader` built — this is why
  the loader exists.)
- **Why per direction?** Headway is a per-direction quantity — the two directions have independent
  vehicle spacing. What would conflating them do to the number? (Also note: the output key is now
  `route:direction`, which is why the gateway and dashboard key delays that way too.)
- **Bunching** (`detectBunching()`): a route can have a normal *average* headway yet run bunched —
  vehicles nose-to-tail, then a long gap. How does the code flag it from the stop-sequence spacing,
  and why is that check scale-free (needs no travel time)?
- **The bug story — your best interview moment here.** The *first* version computed
  `actual_headway = 5 min ÷ vehicle count` over **both directions combined**. Explain, in two or
  three sentences: (a) why that number isn't a headway at all (it treats the whole route as if it's
  traversed in one 5-minute window, and mixes both directions), (b) the symptom — all 162 routes
  read as "ahead of schedule," zero ever late — and how it was caught (checking the live
  distribution), and (c) the fix: a real travel-time scale + per-direction counting, so the score
  can now go positive when service genuinely thins. This diagnose→fix arc is far stronger than
  either "it works" or "it's broken." (Cross-reference the bug ledger entry.)

> **Note:** `crowding-estimator` reads the *same* `vehicle-positions` topic in parallel, in its own
> consumer group, and writes to `crowding-estimates`. It uses the very same direction-resolution and
> per-vehicle-snapshot machinery — the delay fix was modeled on it. You don't have to trace it fully,
> but answer: **why can two services read the same topic without stealing each other's messages?**
> (consumer groups.)

> **Still an honest limitation (keep it in your pocket):** `travel_time ÷ vehicle_count` assumes the
> vehicles the window saw are the vehicles actually in service. A route reporting only 1–2 vehicles
> in a window gives a noisy estimate, and the scheduled headway is route-level (same for both
> directions). It's a *real* metric now, not a biased one — but name its edges before an interviewer does.

_YOUR WRITEUP:_

---

## Stop 5 — The processed topic: `delay-predictions`

**Open:** `DelayPredictorApp.java` — find where the topology writes out (`.to(outputTopic...)`),
and `docker-compose.yml` line 85.

**Anchor:** The computed delay lands on a new topic, `delay-predictions`. The original vehicle
position's journey has now forked: the raw position is still on `vehicle-positions`, and a derived
"delay for route X" record is on `delay-predictions`.

**Answer in your words:**
- What's the shape of the output record? (route ID, score, window times...)
- Why write back to Kafka instead of calling the gateway directly? (decoupling — the same argument
  as Stop 3.)

_YOUR WRITEUP:_

---

## Stop 6 — Serving: Kafka → Redis

**Open:** `api-gateway/src/main/java/com/ttcintelligence/apigateway/KafkaTopicListeners.java`
(the 5 `@KafkaListener`s, lines 41–101) and `RedisStateService.java` (the `set` calls, lines 45–61).

**Anchor:** The gateway has one `@KafkaListener` per topic. Each one's job is tiny: take the Kafka
message and write the **latest value** into Redis under a typed key (`vehicle:<id>`, `delay:<route>`,
`crowding:<id>`, `alert:<id>`, `ripple:<id>`).

**Answer in your words:**
- **Why does Redis exist if Kafka already has all the data?** (This is a top-3 interview question.
  Kafka = the log / full history; Redis = latest-value snapshot for instant reads. Say it in your words.)
- What's the difference between Kafka's "stream of all updates" and Redis's "current state of each key"?
- From the bug ledger (A1): the listener params are typed `ConsumerRecord<String, Object>` and the code
  calls `.value()`. What broke before that fix?

_YOUR WRITEUP:_

---

## Stop 7 — Serving: the WebSocket push

**Open:** `api-gateway/.../LiveWebSocketHandler.java` → `afterConnectionEstablished()` (line 38, note
the `buildSnapshot()` call on 42) and `broadcast()` (around line 56). Plus `WebSocketConfig.java` line 20
(`/ws/live`), `SnapshotService.java`, and how `KafkaTopicListeners` calls `ws.broadcast(...)`.

**Anchor:** When a browser connects to `/ws/live`, the gateway immediately sends a **full snapshot**
from Redis, then **pushes every subsequent update** live. So a client that connects mid-stream still
sees the whole current map instantly, then stays live.

**Answer in your words:**
- Trace the two moments: (a) connect → snapshot, (b) new Kafka message → broadcast. Which method handles each?
- Why send a snapshot on connect at all? (what would a new client see without it?)
- Why a WebSocket and not REST polling for the live feed?
- `sessions` is a `CopyOnWriteArraySet` and sessions are wrapped in `ConcurrentWebSocketSessionDecorator`.
  What concurrency problem is that guarding against? (many clients, many broadcast threads.)

_YOUR WRITEUP:_

---

## Stop 8 — Show: the dashboard draws the dot

**Open:** `dashboard/src/useLiveFeed.js` → the hook (line 35), `new WebSocket(...)` (line 65),
`ws.onmessage` (line 80). Plus `dashboard/src/App.jsx` (line 9 destructures the feed).

**Anchor:** The React app opens the WebSocket, receives the snapshot + live messages, keeps them in
state, and `App.jsx` renders vehicles as markers on a Leaflet map with delay/crowding/alert overlays.

**Answer in your words:**
- How does `useLiveFeed` turn an incoming WebSocket message into updated React state?
- From the bug ledger (W-series): two real bugs lived here — the **staleness prune used the feed's GPS
  timestamp instead of wall-clock receipt time** ("0 vehicles live"), and a **React 18 batching race**
  made live alerts never appear without a reload. Pick one and explain the fix in two sentences.
- The dot has now completed the journey. Write the closing sentence of the whole trace.

_YOUR WRITEUP:_

---

## Stop 9 (Appendix) — The *other* path: a service alert

> Do this one **after** the vehicle trace is solid. It matters because it's structurally different,
> and the contrast is the single best thing you can say about the design.

**Open:** `ingestion-service/main.go` → `pollAlerts()` (197), `alertFingerprint()` (324).
Then `ripple-detector/.../RippleDetectorApp.java` → `buildTopology()` (83, note `builder.table(...)`
line 89) and `buildRipples()` (102). Then `TimescaleDBClient.java` → `getFeedersForStations()`.

**Anchor:** A service alert ("no subway service at Bloor–Yonge") follows a parallel pipeline:
ingestion → `service-alerts` (a **compacted** topic) → `ripple-detector` reads it **as a KTable, not
a stream** → looks up which bus routes feed the affected station → emits one "ripple" per feeder route.

**Answer in your words:**
- **The key contrast:** vehicle positions are read as a **KStream**, alerts as a **KTable**. Why?
  (Events vs. state. A position is a momentary event; an alert is a fact that's true until retracted.)
- What does a **compacted** topic keep, and what's a **tombstone**? How does `buildRipples` handle a
  null value (line 106)?
- `ripple_id = alertId + "-" + feederRouteId` is deterministic. Why does that matter for correctness
  if the same alert gets reprocessed? (idempotency — reprocessing overwrites instead of duplicating.)
- This is the one place in the whole system where a stream processor **joins against the database
  live** (feeder routes). Why is that lookup here and not precomputed?

_YOUR WRITEUP:_

---

## Final checkpoints (grade your own draft)

When you think you're done, you should be able to answer these **without looking**:

- [ ] Name all four layers and which service(s) live in each.
- [ ] "Why Kafka instead of services calling each other directly?"
- [ ] "Why Redis if you already have Kafka?"
- [ ] "Why is a vehicle position a stream but an alert a table?"
- [ ] Point to one real bug in the path and explain the root cause.
- [ ] State one honest limitation of the system (the delay metric is the easy one).

Anything still marked "❓ don't understand yet" → bring it to me and we'll dig into just that stop.
