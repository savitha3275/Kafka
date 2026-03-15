# StreamPulse Kafka Failure Runbook

# Kafka Fault Tolerant Pipeline

This project demonstrates a fault tolerant Kafka pipeline.

Components

Producer
Consumer
3 Kafka Brokers
ZooKeeper

Features

Replication Factor = 3
min.insync.replicas = 2
Idempotent Producer
Failure simulation
Gap detection

How to Run

Start Kafka

docker compose up -d

Create topic

docker exec kafka-1 kafka-topics \
--create \
--bootstrap-server localhost:9092 \
--topic ft-streampulse-events \
--partitions 6 \
--replication-factor 3 \
--config min.insync.replicas=2

Run consumer

python ft_consumer.py

Run producer

python ft_producer.py
----------------------------------------------------

## Single Broker Down

Detection
Broker health alert triggered.

Impact
Writes continue.
Reads unaffected.
No data loss due to replication.

Response
1. Check docker logs kafka-1
2. Restart broker
3. Verify ISR replication.

Verification
Check ISR:
kafka-topics --describe

Check consumer lag:
kafka-consumer-groups --describe.

--------------------------------------------------

Zookeeper:

Explanation

This file creates a Kafka cluster with 3 brokers + Zookeeper.

Zookeeper

Kafka uses it to manage:

broker membership

leader election

cluster metadata

ZOOKEEPER_CLIENT_PORT: 2181

Zookeeper listens on port 2181.

kafka-1 / kafka-2 / kafka-3

Each block creates a Kafka broker.

Example:

KAFKA_BROKER_ID: 1

Unique ID of broker.

KAFKA_ADVERTISED_LISTENERS

Where clients connect.

localhost:9092
localhost:9093
localhost:9094
Fault tolerance configs
KAFKA_DEFAULT_REPLICATION_FACTOR: 3

Each partition replicated to 3 brokers.

KAFKA_MIN_INSYNC_REPLICAS: 2

At least 2 replicas must acknowledge write.

This prevents data loss.

KAFKA_NUM_PARTITIONS: 6

Each topic has 6 partitions → allows parallelism.

3️⃣ Start the Kafka Cluster

Run:

docker compose up -d

Verify:

docker compose ps

Expected:

kafka-1   running
kafka-2   running
kafka-3   running
zookeeper running
4️⃣ Create Fault-Tolerant Topic

Run:

docker exec kafka-1 kafka-topics \
 --create \
 --bootstrap-server localhost:9092 \
 --topic ft-streampulse-events \
 --partitions 6 \
 --replication-factor 3 \
 --config min.insync.replicas=2
Explanation
--topic ft-streampulse-events

Topic name.

--partitions 6

6 partitions → parallel writes.

--replication-factor 3

Each partition stored on 3 brokers.

--config min.insync.replicas=2

At least 2 brokers must acknowledge write.

If only 1 broker available → producer fails instead of losing data.

Verify Topic
docker exec kafka-1 kafka-topics \
 --describe \
 --bootstrap-server localhost:9092 \
 --topic ft-streampulse-events

Example output:

Partition  Leader  Replicas  ISR
0          1       1,2,3     1,2,3
1          2       2,3,1     2,3,1
2          3       3,1,2     3,1,2
3          1       1,2,3     1,2,3
4          2       2,3,1     2,3,1
5          3       3,1,2     3,1,2
Meaning
Field	Meaning
Leader	Broker handling reads/writes
Replicas	All brokers storing copy
ISR	In-Sync Replicas
5️⃣ Part 2 — Instrumented Producer

Create ft_producer.py

Paste the code you already provided.

Explanation

This producer tracks every event to detect failures.

Config
'bootstrap.servers': 'localhost:9092,9093,9094'

Connect to all brokers.

'acks': 'all'

Producer waits until all replicas confirm write.

Ensures no data loss.

'enable.idempotence': True

Guarantees no duplicate messages.

'retries': 10

Retry sending message on failure.

Metrics Tracking
self.metrics = {
 'total_produced':0,
 'total_delivered':0,
 'total_failed':0
}

Tracks pipeline health.

produce_event()

Creates event:

{
  "seq": sequence number,
  "timestamp": time,
  "producer_id": "ft-producer-1"
}

Sequence numbers help detect gaps or duplicates.

Partition Key
key=str(seq % 6)

Ensures events spread across 6 partitions.

Callback

Kafka returns success or failure.

_callback(self, err, msg)

If error:

FAILED seq: 32
Run Method
run(rate=10, duration=300)

Meaning:

10 events/sec

5 minutes

6️⃣ Instrumented Consumer

Create ft_consumer.py

Paste the provided code.

Explanation

Consumer verifies data integrity.

Tracks:

duplicates

missing events

errors

Consumer Config
group.id = ft-verification-group

Consumer group.

auto.offset.reset = earliest

Read from beginning.

enable.auto.commit = False

Manual offset commit.

Important for fault tolerance.

Duplicate Detection
if seq in self.received_seqs

If sequence already seen → duplicate.

Gap Detection

At the end:

missing = expected - received

Detects lost events.

Output:

ZERO GAPS — all events received

Means no data loss.

7️⃣ Running the Test

Use 3 terminals.

Terminal 1 — Start Kafka
docker compose up -d
Terminal 2 — Start Consumer
python ft_consumer.py
Terminal 3 — Start Producer
python ft_producer.py
8️⃣ Failure Simulations
Scenario 1 — Follower Crash

Run:

docker stop kafka-3

Explanation:

Stops one replica broker.

But leader still alive.

Expected:

Producer continues

Consumer continues

No data loss

Bring broker back:

docker start kafka-3

Kafka syncs missing data automatically.

Scenario 2 — Leader Crash

Find leader:

docker exec kafka-1 kafka-topics \
 --describe \
 --bootstrap-server localhost:9092 \
 --topic ft-streampulse-events

Suppose leader = broker 2.

Kill it:

docker stop kafka-2

Kafka performs leader election.

Another broker becomes leader.

Expected:

Small delay (~3–5 sec).

Scenario 3 — Two Brokers Down
docker stop kafka-2 kafka-3

Now only 1 replica alive.

But topic requires:

min.insync.replicas=2

Producer will throw:

NotEnoughReplicasException

Kafka refuses writes to avoid data loss.

Bring broker back:

docker start kafka-2

Writes resume.

Scenario 4 — Consumer Crash

Find process:

ps aux | grep ft_consumer

Kill:

kill -9 PID

Simulates:

OOM crash

system kill

Kafka will detect heartbeat failure.

Group will rebalance.

Scenario 5 — Rolling Restart

Simulates maintenance upgrade.

docker restart kafka-1
sleep 30
docker restart kafka-2
sleep 30
docker restart kafka-3

Expected:

zero downtime

replication handles failover


