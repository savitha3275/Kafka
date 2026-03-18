We design a scalable, secure, and cost-efficient streaming architecture on Amazon Web Services using MSK + Spark + S3 + Snowflake. The system handles 110K events/sec, supports real-time analytics (<5s), ensures GDPR compliance, and stays within the $15K/month budget. The architecture separates ingestion, processing, storage, and serving layers while ensuring fault tolerance and low latency.

🧩 Iteration 1: Service Selection
✅ Ingestion Layer
| Option          | Pros                         | Cons           | Score |
| --------------- | ---------------------------- | -------------- | ----- |
| AWS MSK         | Full Kafka control, scalable | Ops overhead   | 4     |
| AWS Kinesis     | Fully managed                | Vendor lock-in | 3     |
| Confluent Cloud | Easy + managed               | Expensive      | 4     |

👉 Selected: AWS MSK
Justification: Kafka-native ecosystem, better control, cost-effective vs Confluent.

✅ Stream Processing
| Option                     | Pros                 | Cons                | Score |
| -------------------------- | -------------------- | ------------------- | ----- |
| Spark Structured Streaming | Flexible, known tech | Slight latency      | 5     |
| Flink                      | Low latency          | Complex             | 4     |
| ksqlDB                     | Simple SQL           | Limited flexibility | 3     |

👉 Selected: Spark Structured Streaming (EMR)
Why: You already know Spark → faster development + flexible pipelines.

✅ File Ingestion
| Option        | Pros             | Cons            | Score |
| ------------- | ---------------- | --------------- | ----- |
| NiFi          | Visual, powerful | Needs infra     | 5     |
| Lambda        | Serverless       | Limited control | 3     |
| Kafka Connect | Simple           | Less flexible   | 4     |

👉 Selected: Apache NiFi (EC2)
Why: Best for SFTP + CSV ingestion.

✅ Data Lake
| Option     | Pros          | Cons             | Score |
| ---------- | ------------- | ---------------- | ----- |
| Delta Lake | ACID          | Databricks bias  | 4     |
| Iceberg    | Open standard | Slightly complex | 5     |
| Parquet    | Simple        | No ACID          | 3     |

👉 Selected: S3 + Apache Iceberg

✅ Batch Layer

👉 Selected: dbt on Snowflake

Why: Easy transformation + analytics-ready data.

🧱 Architecture Diagram (EXPLAINABLE IN INTERVIEW)
Sources:
 Web (30K/s) ─┐
 Mobile (20K/s) ─┼──> MSK (Kafka Cluster)
 CDC (5K/s) ───┘
 SFTP (NiFi) ───────┘

Kafka Topics:
 streaming.raw.*

        │
        ▼
Spark Structured Streaming (EMR)
 - Enrichment
 - Window aggregations
 - Viral detection

        │
        ├──> streaming.enriched.user-events
        ├──> streaming.aggregated.content-metrics
        ├──> streaming.alerts.viral-content

        ▼
Sinks:
 S3 (Iceberg Data Lake)
 Snowflake (Analytics)
 Redis (Real-time dashboard)

Monitoring:
 CloudWatch + Prometheus

Security:
 IAM + TLS + SASL

Network:
 VPC (Private Subnets)

Explanation (IMPORTANT for interview)

Kafka acts as central event backbone
Spark processes real-time transformations
S3 = cheap storage
Snowflake = analytics layer
Redis = low latency dashboards

📊 Iteration 2: Topic Design
| Topic                                | Partitions | Key         | Retention | Replication | Format |
| ------------------------------------ | ---------- | ----------- | --------- | ----------- | ------ |
| streaming.raw.web-interactions       | 48         | user_id     | 3 days    | 3           | Avro   |
| streaming.raw.mobile-interactions    | 48         | user_id     | 3 days    | 3           | Avro   |
| streaming.raw.partner-events         | 12         | event_id    | 7 days    | 3           | Avro   |
| streaming.raw.database-cdc           | 24         | primary_key | 3 days    | 3           | Avro   |
| streaming.enriched.user-events       | 48         | user_id     | 5 days    | 3           | Avro   |
| streaming.aggregated.content-metrics | 12         | content_id  | 7 days    | 3           | Avro   |
| streaming.alerts.viral-content       | 6          | content_id  | 2 days    | 3           | JSON   |
| streaming.dead-letter                | 6          | event_id    | 7 days    | 3           | JSON   |

🧾 Schema Design
✅ Raw Event (Explanation)

event_id → unique tracking
user_id → partitioning key
action → behavior
timestamp → event time (important for windows)
country → GDPR routing

👉 Add:

session_id
app_version
ip_address

✅ Enriched Event

Adds:

region → GDPR logic
user_segment → personalization
content_genre → analytics
engagement_score
session_duration

✅ Viral Alert Event

Used for:

real-time alerts
dashboards
notifications

🧠 Schema Registry
| Setting       | Value             | Reason                     |
| ------------- | ----------------- | -------------------------- |
| Format        | Avro              | compact + schema evolution |
| Compatibility | Backward          | safe updates               |
| Validation    | Enabled           | prevent bad data           |
| Naming        | TopicNameStrategy | simple                     |

🔐 Iteration 3: Security
Authentication

| Component | Method     |
| --------- | ---------- |
| Producers | IAM + SASL |
| NiFi      | IAM roles  |
| Spark     | IAM role   |
| S3        | IAM        |
| dbt       | Key pair   |
| BI        | OAuth      |

Authorization
| Principal        | Topics   | Ops        |
| ---------------- | -------- | ---------- |
| svc-web-producer | raw.web  | write      |
| svc-spark        | all      | read/write |
| svc-s3           | enriched | read       |

🇪🇺 GDPR Flow
Event → Spark Processing
          │
          ▼
Check country → derive region

EU Users

Topic: streaming.eu.user-events
S3: s3://streampulse-eu (eu-west-1)
Snowflake: EU schema
Retention: 30 days

Non-EU

Topic: streaming.us.user-events
S3: US bucket
Retention: 90 days

Right to Delete
| Step | Action           |
| ---- | ---------------- |
| 1    | API request      |
| 2    | Find user data   |
| 3    | Delete from S3   |
| 4    | Delete Snowflake |
| 5    | Confirm          |

⚠️ Failure Analysis
| Component | Failure      | Recovery       |
| --------- | ------------ | -------------- |
| MSK       | Broker crash | auto rebalance |
| Spark     | OOM          | restart        |
| NiFi      | SFTP down    | retry          |
| S3        | throttling   | backoff        |
| dbt       | SQL error    | rerun          |

💰 Cost Estimate (IMPORTANT)
| Service   | Cost    |
| --------- | ------- |
| MSK       | ~$2,100 |
| Storage   | ~$9,000 |
| EMR       | ~$560   |
| NiFi      | ~$140   |
| S3        | ~$3,000 |
| Snowflake | ~$1,000 |

👉 Total ≈ $13K/month ✅ within budget

💡 Cost Optimization
Optimization	    Benefit
MSK Serverless	    reduce infra mgmt
Spot instances	    save ~70%
S3 tiering	cheaper storage
Reduce retention	lower cost
