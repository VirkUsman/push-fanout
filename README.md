# push-fanout

One price drop reaches about 40,000 watching devices in a few seconds. Each
person is told once, including when a consumer dies holding a batch, when the
provider rejects a send, and when somebody reruns the job because they are not
sure it worked the first time.

Go 1.23, RabbitMQ, Postgres.

```
internal/fanout/event.go     the event, the watcher, the sharding
internal/fanout/worker.go    claim, send, settle
internal/store/              who has already been told, and the lease
internal/queue/              the broker boundary
internal/queue/rabbit/       the real one
internal/queue/memory/       the same contract, able to lose a message on request
cmd/fanoutd/                 consumers, the age alarm, the stale claim sweep
```

## What went wrong before

A consumer that died halfway through meant somebody got the same alert four
times while somebody else got none. Both halves come from the same place: the
queue delivers at least once and nothing downstream was idempotent, so a
redelivery was indistinguishable from new work, and a crash before the
acknowledgement lost the work that had not been redelivered yet.

At least once delivery is not a defect to be fixed in the broker. Exactly once
delivery does not exist over a network. What exists is at least once delivery
into an idempotent consumer, and that is what this is.

## The unit is the person, not the device or the message

The deduplication key is `event_id/person_id`.

Per message would be wrong: a redelivery is a different delivery of the same
message and has to collapse onto the first.

Per device would be wrong in the way customers notice: somebody with a phone
and a tablet would be told twice about one price drop. A person is notified
once, and that notification goes to all of their devices, so the provider call
takes a person and a list of devices rather than a device.

Per SKU would be wrong in the other direction: two genuine price drops on the
same item are two notifications, and there is a test that says so.

## A claim is a lease, not a fact

The two obvious orderings both lose something.

| Order | What a crash in the middle costs |
|---|---|
| Send, then record | the person is told again, which is the original complaint |
| Record, then send | the person is never told, and nobody finds out |

A missed price alert is worse than a repeated one, because nobody notices it,
including the person who wanted it. But accepting duplicates to avoid it is
not the trade it looks like, because there is a third option.

So a row has two states. `Claim` inserts it unsent, which is a worker saying it
intends to send. `MarkSent` settles it. `Release` gives it back when the send
failed and the shard is going to be retried anyway. A worker that dies holding
a claim leaves it stuck, and `ReclaimStale` frees claims older than the lease
so another worker picks them up.

Duplicates are then bounded to the crash window, and losses to zero. The one
rule that must not be broken is that a settled claim is never freed, by
`Release` or by the sweep, and both halves of that have a test.

    Claim      ->  held                    (this worker will send)
    MarkSent   ->  settled                 (sent, and never reopened)
    Release    ->  gone, if not settled    (failed, let the retry take it)
    Reclaim    ->  gone, if not settled and older than the lease

`Claim` takes a whole shard in one statement. `INSERT ... ON CONFLICT DO
NOTHING ... RETURNING person_id` gives back exactly the rows it inserted, so
the set this worker owns comes out of the same round trip that takes it.
Reading first and then inserting would be two statements with a race between
them.

## Why Postgres and not Redis

A Redis key with a TTL is the usual choice for an idempotency record. An
eviction under memory pressure is silent, and what it costs here is a second
push notification to a real person. The row is small, written once per person
per event, and swept on a retention window, so putting it in the database the
service already runs on costs very little and cannot vanish.

## Sharding

500 watchers per message, so 40,000 people is 80 messages.

One message per watcher would mean 40,000 publishes from whatever handled the
price change, which is a long transaction and a slow producer. One message for
the whole event cannot be shared between consumers, and a consumer that died
would take the entire fanout with it. In between, a redelivered shard is a few
hundred duplicate checks rather than forty thousand.

## The alarm is on the age of the oldest message

Not depth and not throughput.

Depth spikes to 80 during a normal fanout and drains in seconds, so alarming on
it means either a threshold nobody trusts or an alert every time the thing
works. Throughput looks healthy right up until consumers start dying, because
the survivors take their share and the graph keeps moving. Age is the only one
of the three that answers the question an operator actually has, which is
whether the queue is falling behind.

There is no way to read it over AMQP: a client sees the messages delivered to
it, and the head of a queue it is keeping up with is by definition not waiting.
The management plugin exposes `head_message_timestamp`, so that is a dependency
of the alarm and not of the service, and `fanoutd` says so at startup if it is
missing rather than running with the alarm quietly dark.

Two things about that field, both found by reading what the broker returned:
it is in **seconds** while most of the same API is in milliseconds, and parsing
it as milliseconds gives an age of about 55 years. It also refreshes on the
plugin's statistics interval, five seconds by default, so it lags.

## Retries and the dead letter queue

A failed message is republished to the tail with its attempt count raised, and
the original acknowledged. It is not rejected with requeue, for two reasons.
Requeue puts the message back at the head, where a poison message is handed
straight back to a consumer in a tight loop and starves everything behind it.
And AMQP's redelivered flag is a boolean, so it cannot carry an attempt count,
which a retry limit needs.

Five attempts, then the dead letter queue, which is drained by a job rather
than by a person.

## Running the worker

    DATABASE_URL=postgres://localhost:5432/fanout?sslmode=disable \
    AMQP_URL=amqp://guest:guest@localhost:5672/ \
    RABBIT_MANAGEMENT_URL=http://guest:guest@localhost:15672 \
      go run ./cmd/fanoutd

The sender in `cmd` only logs. A real deployment swaps in the provider client
and nothing else changes, because the worker talks to an interface.

## How this is tested

    go test ./...                                   35 cases, in process
    AMQP_URL=... DATABASE_URL=... go test ./...     60, adding the real broker and database

Against throwaway containers on random ports:

    docker run -d --name fo-pg -e POSTGRES_PASSWORD=postgres -p 127.0.0.1::5432 postgres:16
    docker run -d --name fo-mq -p 127.0.0.1::5672 -p 127.0.0.1::15672 rabbitmq:3-management
    export DATABASE_URL="postgres://postgres:postgres@127.0.0.1:$(docker port fo-pg 5432/tcp | cut -d: -f2)/postgres?sslmode=disable"
    export AMQP_URL="amqp://guest:guest@127.0.0.1:$(docker port fo-mq 5672/tcp | cut -d: -f2)/"
    export RABBIT_MANAGEMENT_URL="http://guest:guest@127.0.0.1:$(docker port fo-mq 15672/tcp | cut -d: -f2)"
    go test -race ./...
    docker rm -f fo-pg fo-mq

`docker compose up --build` starts the broker, the database and one
consumer.

The in process broker is not a mock. It implements the same interface, is held
to the same conformance suite in `internal/queue/queuetest`, and adds one
thing a real broker will not do on request: lose a message at a chosen moment.
Two moments, in fact, and the difference between them is the whole point.

- `LoseBeforeHandling` is a worker that died before doing anything. The shard
  comes back and is done in full. Nothing was sent twice because nothing was
  sent.
- `LoseAfterHandling` is the dangerous one. The notifications went out and the
  acknowledgement never arrived, so the broker gives the shard to somebody
  else, and the only thing between that consumer and a second round of pushes
  is the record of who has already been told.

The first version of that test only simulated the harmless case, so it passed
with deduplication switched off entirely. That was found by deleting the
deduplication and checking which tests noticed. Four do now.

`TestEndToEndThroughRabbitAndPostgres` runs 2,000 watchers through the real
broker and the real database with four consumers, publishes the same event
twice, and asserts one notification per person and 2,000 settled rows.

The race detector found a real bug in the broker: an amqp091 channel is not
safe for concurrent use, and the first version shared one between publishing
and consuming. Consumers now open their own channel and publishes are
serialised, which also stops a consumer sitting in a handler from blocking a
publisher.

## Measured

Apple M1 Max (10 cores), Go 1.27, Postgres 16 and RabbitMQ 3 (management
image) in Docker containers under Colima on the same machine, three
iterations each.

    go test -run '^$' -bench . -benchtime 3x ./internal/fanout

Worker cost for one 500 watcher shard (claim, send, settle), with a
recording sender:

| Store | Time per shard | People per second |
|---|---|---|
| in memory | 0.96 ms | 519,623 |
| Postgres | 7.74 ms | 64,641 |

Forty thousand watchers (80 shards) through the real broker and database,
published, consumed, claimed and settled, prefetch 4, asserting one
notification per person and no duplicates after each iteration:

| Consumers | Provider round trip per send | Time for 40,000 | People per second |
|---|---|---|---|
| 1 | none | 0.86 s | 46,286 |
| 4 | none | 0.33 s | 122,489 |
| 8 | none | 0.32 s | 127,068 |
| 8 | 1 ms | 6.98 s | 5,735 |
| 16 | 1 ms | 3.51 s | 11,387 |

Both tables are after the fix below, on a fresh database. Before it, the
first table read 1.83 ms and 9.27 ms and the single consumer row read 5.81 s
(6,886 people/s).

So "about 40,000 devices in a few seconds" holds on this setup, provided the
provider call takes about a millisecond and there are 8 to 16 consumers.
With a slower provider the provider is the limit, not the queue or the
database: the sender here is called one person at a time inside a shard.

### Why one consumer took 5.8 s and four took 0.5 s

Not the broker. The single consumer case is the first sub-benchmark, so it
always ran on a table that autovacuum had not analysed yet, and the
deduplication `UPDATE` in `MarkSent` went quadratic there.

- Running only the one consumer case on a table that had already been
  analysed took 1.01 s. On a freshly created table it took 10.8 s. Same code,
  same broker, same prefetch.
- `auto_explain` on the slow run logged 70 `MarkSent` statements over 30 ms,
  rising to 250 ms each, every one with the plan
  `Index Cond: (event_id = $1)` and `Filter: (person_id = ANY ($2))`: the
  primary key was used for the event only, and every row of the event written
  so far was read to find 500 people.
- The cause is the plan cache. pgx prepares each statement once per
  connection. After five runs Postgres switches to a generic plan if it looks
  no worse, and it made that choice while the table held a few hundred rows.
  The plan then stayed for the life of the connection as the event grew to
  40,000 rows. With four or more consumers the run came later, after
  autovacuum had analysed the table, and the plan was fine.

This is a real defect, not a benchmark artefact: a new large event on a
long-lived connection hits exactly this. The fix: `MarkSent` and `Release`
run as unnamed statements (`pgx.QueryExecModeExec`), so they are planned with
the real array and the real table size on every call, and they join on
`unnest` so each person is looked up by the whole key.
`TestMarkSentStaysFastAsAnEventGrows` reproduces it with one connection and a
never-analysed table: the slowest 500 person `MarkSent` past 25,000 rows was
194 ms before the fix and 9 ms after.

What is left between one consumer and four is the work itself: 0.86 s for 80
shards is 10.8 ms a shard, of which the Postgres claim and settle are about
7.7 ms (the first table) and the rest is the broker round trip with prefetch 4
and one ack per shard.

Containers on a laptop are not a production broker. Treat these as a
floor for the logic and the SQL, not a capacity plan.

`TestFortyThousandWatchersFiveRepublishes` is the same size as a
correctness test: five republishes of one event, four consumers racing
on real Postgres, 80 shards, 40,000 people each notified once.

## What this does not do

No scheduling or quiet hours. A price drop at 3am is sent at 3am.

No batching of several drops into one notification for one person. Somebody
watching nine things that all drop at once gets nine, which is the next thing
worth fixing and is a product decision rather than a delivery one.

No ordering guarantee between two events for the same SKU. They are
deduplicated independently and either may land first.
