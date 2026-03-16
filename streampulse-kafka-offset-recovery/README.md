# StreamPulse Kafka Offset Replay & Recovery Toolkit

This project implements operational tools for managing Apache Kafka pipelines.

Tools included:

1. Event Replay Tool
Replay Kafka events from:
- beginning
- specific timestamp
- specific offset

2. Offset Reset Tool
Reset consumer group offsets for incident recovery:
- earliest
- latest
- timestamp-based reset

3. Idempotent Consumer
Duplicate-safe Kafka consumer using SQLite deduplication.

4. Lag Dashboard
Real-time monitoring of Kafka consumer lag across multiple consumer groups.

Tech Stack
- Apache Kafka
- Python
- confluent-kafka
- SQLite
- CLI tools

Architecture

Producer → Kafka Topics → Idempotent Consumer → SQLite Dedup Store

Operational Tools
- Replay Tool
- Offset Reset Tool
- Lag Dashboard

Example Commands

Replay events

python replay_tool.py \
--topic streaming.user.interactions \
--mode time \
--hours-ago 1

Reset offsets

python offset_reset_tool.py \
--group idempotent-consumer-v1 \
--topic streaming.user.interactions \
--action earliest

Run consumer

python idempotent_consumer.py

Run lag dashboard

python lag_dashboard.py