# ⚡ ChargeGrid

**An EV charging network backend, built to learn BullMQ, RabbitMQ and Kafka through one real-world system.**

Each broker in this project does the job it is actually best at. By the end you should be able
to answer the interview question *"Kafka vs RabbitMQ vs a job queue, when would you use which?"*
from experience, not from a blog post.

---

## 1. The real-world problem

You run a network of EV chargers across cities (Pune, Mumbai, Bengaluru…). Drivers open your app,
pick a charger, plug in, and pay per kWh at the end.

This is harder than it looks, and every hard part maps to a messaging problem:

| Real-world difficulty | Why it's hard | Which tool solves it here |
|---|---|---|
| Chargers are **physical machines on flaky 4G** | You can't call them like an API and wait. They may be offline, slow, or reboot mid-command. | **RabbitMQ**: commands are queued per charger, acked when done, dead-lettered when rejected |
| Every charger sends a **meter reading every second** | Thousands of chargers = a firehose. Several teams (billing, analytics, ops) all need the same data. | **Kafka**: a durable, partitioned stream many consumer groups read independently, and can re-read |
| After charging: **receipt + email**, and "give up if the charger never answered" | Email providers fail. Timeouts must fire even if nobody is watching. | **BullMQ**: background jobs with retries, exponential backoff and delayed jobs |
| Later: **payments** (hold money before charging, charge the exact amount after) | Money must never be lost or double-charged across failures. | Phase 3 of the [roadmap](docs/ROADMAP.md) |

---

## 2. Architecture

```mermaid
flowchart LR
    Driver([Driver app / curl]) -->|HTTP| API

    subgraph Node services
      API[api<br/>Express]
      SIM[station-simulator<br/>the physical chargers]
      MET[metering]
      ANA[analytics]
      WRK[worker<br/>BullMQ]
    end

    API -- "start/stop commands<br/>(topic exchange)" --> RMQ[(RabbitMQ)]
    RMQ -- "1 queue per charger" --> SIM
    SIM -- "started / stopped / rejected" --> RMQ
    RMQ -- "station events" --> API
    RMQ -. "rejected commands" .-> DLQ[(dead-letter queue)]

    SIM -- "meter reading every second" --> KAFKA[(Kafka<br/>charger.telemetry<br/>3 partitions)]
    KAFKA -- "group: metering" --> MET
    KAFKA -- "group: analytics" --> ANA

    API -- "delayed start-timeout job" --> REDIS[(Redis / BullMQ)]
    MET -- "receipt job" --> REDIS
    REDIS --> WRK

    API --- PG[(Postgres)]
    MET --- PG
    WRK --- PG
```

Five small Node processes, four pieces of infrastructure, one repo. All Node services run on
your machine (so you can read logs and restart them one by one); only the infrastructure runs in Docker.

---

## 3. The three brokers: what each one does *in this project*

### 🐂 BullMQ: "work our backend must finish eventually"
**File:** `services/worker/index.js`, queues in `shared/queues.js`

| Job | Concept it teaches |
|---|---|
| `receipts`: compute the bill, save the receipt, "email" it | **Retries with exponential backoff** (the email step fails 30% of the time on purpose), **idempotent jobs** (`ON CONFLICT DO NOTHING` so a retry doesn't create two receipts), `UnrecoverableError` (don't retry what can never succeed) |
| `session-timeouts`: if a charger hasn't confirmed within 15s, fail the session | **Delayed jobs**: a timer that survives restarts, unlike `setTimeout` |

**Why BullMQ and not RabbitMQ/Kafka here?** These are *tasks* for our own Node workers, not messages
between systems. BullMQ gives retries, backoff, delays, progress, concurrency and a dashboard out of
the box, and you already run Redis. It's the right tool for 80% of "do this in the background" needs,
in apps of any size.

### 🐇 RabbitMQ: "commands to specific machines, and their replies"
**Files:** `shared/rabbit.js` (topology), `services/api/routes/sessions.js` (publish),
`services/station-simulator/index.js` (consume), `services/api/consumers/stationEvents.js`

| Feature | Concept it teaches |
|---|---|
| `station.commands` **topic exchange** with routing keys like `pune.PUN-01.start` | **Smart routing**: the broker decides which queue gets the message |
| One durable queue per charger | **Point-to-point delivery**: a command is handled by exactly one consumer |
| `POST /stations/broadcast` → `pune.all.announce` | **Wildcard bindings**: one message reaches every charger in a city |
| Manual `ack` / `nack`, `prefetch(1)` | **Delivery guarantees and backpressure**: unacked messages are redelivered |
| `station.dlx` → `station.commands.dead` | **Dead-letter queues**: rejected commands are parked for inspection, not lost |
| Confirm channel + `persistent: true` | **Publisher confirms and durability**: the broker promises it stored the message |

**Why RabbitMQ and not Kafka here?** Each command has exactly one recipient, must be processed once,
then can be deleted. We want per-message acks, flexible routing and dead-lettering. That is
RabbitMQ's home ground. Kafka has no per-message ack or routing; you'd be fighting it.

### 🪵 Kafka: "a stream of facts that many teams read independently"
**Files:** `shared/kafka.js`, `services/station-simulator/index.js` (produce),
`services/metering/index.js`, `services/analytics/index.js` (consume)

| Feature | Concept it teaches |
|---|---|
| Topic `charger.telemetry` with **3 partitions**, message key = `stationId` | **Partitioning and ordering**: all readings of one charger stay in order on one partition |
| Two **consumer groups** (`metering`, `analytics`) | **Fan-out without copying**: each group gets every message and tracks its own offset |
| `npm run analytics:replay` | **Replay**: rebuild state from history. Messages aren't deleted when read |
| Cumulative meter value + `last_reading_seq` guard | **At-least-once delivery means duplicates happen**: consumers must be idempotent |
| Run 2–4 `metering` instances | **Scaling via partitions**: max useful consumers in a group = number of partitions |

**Why Kafka and not RabbitMQ here?** High-volume, append-only facts ("PUN-01 delivered 2.31 kWh at
10:04:05") that several independent consumers want, now and in the future, including ones that don't
exist yet. A new fraud-detection team can start reading tomorrow *from the beginning*.

### Side-by-side

| | BullMQ | RabbitMQ | Kafka |
|---|---|---|---|
| Mental model | To-do list for workers | Post office | Append-only log / ledger |
| After a message is processed | Kept as completed job (configurable) | Deleted | Kept until retention expires |
| Replay old messages | ❌ | ❌ | ✅ |
| Routing | By queue name | Exchanges + bindings (rich) | By topic + key → partition |
| Ordering | Per queue (FIFO-ish with concurrency) | Per queue | Per partition |
| Built-in retries / delays | ✅ first-class | Via DLX + TTL tricks | ❌ you build it |
| Typical scale | Thousands of jobs/s | Tens of thousands msgs/s | Millions of msgs/s |
| Runs on | Redis | Erlang broker | JVM broker cluster |
| Use it when… | Background work for your own app | Commands/tasks between services | Event streams, many consumers, history |

---

## 4. Life of one charging session

1. `POST /sessions` → API inserts a row `REQUESTED`, publishes `pune.PUN-01.start` to RabbitMQ,
   adds a **delayed** BullMQ job `start-timeout`, and returns **202 Accepted** (not 200: nothing has
   started yet).
2. RabbitMQ routes the command into `station.PUN-01.commands`. The simulator consumes it, starts
   charging, publishes a `started` event, then `ack`s the command.
3. API's event consumer moves the session to `CHARGING`.
4. Every second the simulator produces a reading to Kafka (key `PUN-01` → always the same partition).
5. `metering` updates `energy_kwh`; `analytics` updates its live stats. Same messages, two groups.
6. The car is full after 30s (or you call `POST /sessions/:id/stop`). The simulator sends a
   **final** reading to Kafka and a `stopped` event to RabbitMQ → session `COMPLETED`.
7. `metering` sees `final: true` → enqueues a BullMQ `receipts` job.
8. `worker` computes the bill, saves the receipt, "emails" it to `emails/<sessionId>.txt`,
   retrying the flaky email step with backoff.
9. 15s after step 1 the `start-timeout` job fires, sees the session isn't `REQUESTED` anymore,
   and does nothing. Had the charger never answered, it would have failed the session.

---

## 5. Run it

**Prerequisites:** Node 20+, Docker Desktop.

```bash
npm install
npm run infra:up        # Postgres, Redis, RabbitMQ, Kafka, Kafka UI
# wait ~20s for Kafka & RabbitMQ to boot
npm run setup           # tables, seed stations, Kafka topic
npm run dev             # starts all 5 services with colored log prefixes
```

### Dashboards

| What | URL | Login |
|---|---|---|
| API | http://localhost:3000 | |
| Bull Board (BullMQ jobs) | http://localhost:3000/admin/queues | |
| RabbitMQ management | http://localhost:15672 | `chargegrid` / `chargegrid` |
| Kafka UI | http://localhost:8080 | |

### Try it

```bash
# list stations
curl localhost:3000/stations

# start charging (copy the session id from the response)
curl -X POST localhost:3000/sessions -H 'Content-Type: application/json' \
  -d '{"stationId":"PUN-01","userEmail":"you@example.com"}'

# watch it change: REQUESTED -> CHARGING -> COMPLETED, then amount appears
curl localhost:3000/sessions/<id>

# stop early
curl -X POST localhost:3000/sessions/<id>/stop

# broadcast to every charger in Pune
curl -X POST localhost:3000/stations/broadcast -H 'Content-Type: application/json' \
  -d '{"city":"pune","message":"Firmware update tonight"}'

# recent sessions with receipts
curl localhost:3000/sessions
```

A `requests.http` file is included if you use the VS Code REST Client extension.

---

## 6. Experiments: break it to understand it

Do these in order. Each one shows a property you'll be asked about in interviews.

| # | Do this | What you'll see | Lesson |
|---|---|---|---|
| 1 | Start a session, look at Bull Board while the receipt runs | Some jobs fail 1–3 times, then complete; delays grow 2s → 4s → 8s | Retries + backoff; why job steps must be idempotent |
| 2 | Stop only the `station` service (run services individually, see below), start a session, wait 15s | Session becomes `FAILED: Station did not confirm start in time` | Delayed jobs as distributed timers |
| 3 | …then start `station` again | The queued start command is delivered anyway; API logs *"started too late; sending compensating stop"* | Messages wait for consumers; **compensating actions** |
| 4 | `STATION_FAIL_RATE=1 npm run station`, start a session | Command lands in `station.commands.dead` (RabbitMQ UI → Queues) | Dead-letter queues |
| 5 | Broadcast to `pune`, then to the whole network (omit `city`) | Only Pune chargers log the first one; all log the second | Topic exchange wildcards |
| 6 | Stop `metering` mid-charge, wait 10s, start it again | It catches up on every missed reading; final kWh is correct | Kafka offsets; consumers can be down without data loss |
| 7 | Run 2, then 4 terminals of `npm run metering` while charging on 3+ stations | Partitions get split between instances; the 4th instance is idle | Partition count caps consumer parallelism |
| 8 | After a few sessions: `npm run analytics:replay` | A fresh group rebuilds all stats from offset 0 | Replay: the thing RabbitMQ can't do |
| 9 | Kafka UI → topic → messages: check the partition of each `PUN-01` message | Always the same partition | Keys → ordering guarantees |
| 10 | Kill `station` mid-charge (Ctrl+C) | Session stays `CHARGING` forever 😬 | A real gap: you need heartbeats + a watchdog (roadmap Phase 2) |

Run services individually in separate terminals instead of `npm run dev` when experimenting:
`npm run api`, `npm run station`, `npm run metering`, `npm run analytics`, `npm run worker`.
Tweak behaviour with env vars (see `.env.example`), e.g. `EMAIL_FAIL_RATE=0.8 npm run worker`.

---

## 7. Known weaknesses (on purpose)

These are left in deliberately; fixing them *is* the next phase of learning.

- **Dual-write problem** in `POST /sessions`: DB insert and RabbitMQ publish aren't atomic.
  A crash between them leaves a session that never gets a command. → *Outbox pattern*
- **Lost power = stuck session** (experiment 10). → *Heartbeats, watchdog job*
- **Money as floating point** (`NUMERIC` parsed to JS `Number`). → *Integer paise in Phase 3*
- No auth, no rate limiting, no tracing across services.
- Simulator state is in memory.

---

## 8. Project structure

```
chargegrid/
├── docker-compose.yml          # Postgres, Redis, RabbitMQ, Kafka (KRaft), Kafka UI
├── scripts/setup.js            # tables + seed + Kafka topic
├── shared/
│   ├── config.js               # every knob, overridable by env
│   ├── db.js                   # pg pool
│   ├── stations.js             # the charger list
│   ├── queues.js               # BullMQ queues        ← BullMQ
│   ├── rabbit.js               # exchanges, queues, DLX ← RabbitMQ
│   └── kafka.js                # client, topic names  ← Kafka
├── services/
│   ├── api/                    # Express: HTTP + station-event consumer + Bull Board
│   ├── station-simulator/      # fake physical chargers
│   ├── metering/               # Kafka group "metering" → BullMQ receipts
│   ├── analytics/              # Kafka group "analytics", supports replay
│   └── worker/                 # BullMQ workers
├── docs/ROADMAP.md             # how this project grows (payments next)
└── requests.http
```

> Note: this uses `kafkajs` because its API is the clearest for learning. It isn't actively
> developed anymore; production Node teams increasingly use `@confluentinc/kafka-javascript`,
> which offers a KafkaJS-compatible API, so what you learn here transfers directly.

---

## 9. Interview questions this project prepares you for

- When would you choose Kafka over RabbitMQ, and vice versa? When is a Redis job queue enough?
- What does at-least-once delivery mean, and how do you make a consumer idempotent?
- How does Kafka guarantee ordering? What breaks it?
- Why can't you have more active consumers than partitions in a group?
- What is a dead-letter queue, and what do you do with messages in it?
- Why return 202 instead of 200 for an async operation?
- What is the dual-write problem and how does the outbox pattern solve it?
- What's a compensating action? How does it relate to sagas?

**Next:** read [docs/ROADMAP.md](docs/ROADMAP.md).
