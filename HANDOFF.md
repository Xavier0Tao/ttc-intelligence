# Tonight: CI + TopologyTestDriver, tailored to your actual repo

I checked your local TTC Intelligence copy against the generic starter I sent
earlier. Three things in that starter would have cost you time tonight:

1. **Java is 17, not 21** (all four Maven modules), Kafka is **3.6.2**,
   Confluent **7.5.0**, Go is **1.22** in `ingestion-service/` (not
   `ingestion/`). There is no root pom — each module builds standalone, and
   `delay-predictor/pom.xml` reads Avro schemas from `../schemas`, so CI must
   check out the whole repo and build per-module.
2. **The dashboard has no `package-lock.json`**, so `npm ci` would fail.
   The workflow below leaves the dashboard out until you commit a lockfile.
3. **The real blocker:** `buildTopology(...)` takes a concrete
   `TimescaleDBClient`, whose constructor starts a Hikari pool. A test fake
   that subclasses it still runs that constructor and tries to connect to
   Postgres. The one small refactor below fixes that and is itself a good
   interview talking point (dependency inversion for testability).

## Step 1 — the refactor (2 minutes, 3 small edits)

New file `delay-predictor/src/main/java/com/ttcintelligence/delaypredictor/ScheduledHeadwayLookup.java`:

```java
package com.ttcintelligence.delaypredictor;

import java.util.OptionalDouble;

/** Scheduled-headway lookup, abstracted so topologies can be unit-tested
 *  without a live TimescaleDB. */
public interface ScheduledHeadwayLookup {
    OptionalDouble getScheduledHeadway(String routeId, int hourOfDay);
}
```

Then:
- `TimescaleDBClient`: change declaration to
  `public class TimescaleDBClient implements ScheduledHeadwayLookup, AutoCloseable`
  and add `@Override` on `getScheduledHeadway`.
- `DelayPredictorApp`: change the `db` parameter type from `TimescaleDBClient`
  to `ScheduledHeadwayLookup` in both `buildTopology(...)` and
  `toPrediction(...)`. `main` still passes the real client — no behaviour change.

## Step 2 — test dependencies in `delay-predictor/pom.xml`

Add inside `<dependencies>` (versions match what you already pin):

```xml
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-streams-test-utils</artifactId>
    <version>${kafka.version}</version>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>org.junit.jupiter</groupId>
    <artifactId>junit-jupiter</artifactId>
    <version>5.10.2</version>
    <scope>test</scope>
</dependency>
```

Note: your pom has no surefire pin, so Maven's default surefire for your
Maven version runs the tests. If `mvn test` reports "Tests run: 0", pin
`maven-surefire-plugin` 3.2.5 in `<build><plugins>` — older defaults don't
discover JUnit 5.

## Step 3 — the test

Copy `DelayPredictorTopologyTest.java` (next to this file) to
`delay-predictor/src/test/java/com/ttcintelligence/delaypredictor/`.

It tests your real topology, not a toy copy:
- two distinct vehicles on route 501 in one 5-minute window (plus a duplicate
  record for one vehicle, proving the `HashSet` dedup) → actual headway
  5/2 = 2.5 min, stubbed scheduled 2.0 → `delay_score` 0.5;
- nothing emits before stream time passes window end + 30s grace
  (your `suppress(untilWindowCloses(...))`), then exactly one record;
- no scheduled headway for the route/hour → window is filtered, no output.

Avro in tests uses Confluent's mock registry (`mock://...` URL passed as the
schema-registry URL), so no broker and no registry need to run.

Run it: `cd delay-predictor && mvn -B test`

## Step 4 — CI

Copy `ci.yml` (next to this file) to `.github/workflows/ci.yml` in the repo.
It builds/tests the four Java modules in a matrix (Java 17, Maven cache) and
vets/tests the Go ingestion service (version read from `go.mod`).

Push, watch the Actions tab go green, and the resume line is simply true:
"Tested stateful topologies with Kafka Streams TopologyTestDriver and run CI
on every push via GitHub Actions (build + test)."

## Honest caveat

I wrote these against your code as of the local copy (delay-predictor,
Kafka 3.6.2 APIs) but could not compile them here — no JDK/Maven on my
machine. If the first `mvn test` throws a compile error, paste it to me and
I'll fix it with you; the likely suspects are the generated Avro builder
method names (`setVehicleId`/`setRouteId`, matching the getters your code
already uses).
