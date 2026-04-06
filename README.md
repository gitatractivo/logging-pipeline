# Distributed Logging & Monitoring Pipeline

An SRE-grade, high-throughput distributed logging and monitoring pipeline built from the ground up using **Go**, **Kafka (KRaft)**, and the **ELK Stack** (Elasticsearch & Kibana). 

This project explores building resilient infrastructure, focusing on decoupling ingestion, ensuring durability, and offering highly queryable observability.

---

## 🏗️ Architecture 

```text
[Producers (Go)] ──> [Kafka (KRaft Mode)] ──> [Consumer Service (Go)] ──> [Elasticsearch]
                                                                                  │
                                                                             [Kibana Dashboard]
```

1. **Producer Service**: Simulates various microservices (`order-service`, `auth-service`, `payment-service`) emitting structured JSON application logs. 
2. **Kafka Broker**: Acts as a resilient ingestion buffer. Runs natively using KRaft (bypassing Zookeeper) for reduced operational overhead. Topic: `logs`.
3. **Consumer Service**: A continually polling worker pulling batches of logs, parsing them against strict structs, and managing offsets.
4. **Elasticsearch / Kibana**: The destination storage layer optimized for parsing and visualizing time-series log data. 

---

## 🚀 Getting Started

Ensure you have **Docker** and **Make** installed on your system.

### Central Commands

We use a central `Makefile` to orchestrate actions. Open your terminal in the repository root and run:

| Command | Description |
|---|---|
| `make build` | Builds the Go Docker images for the Consumer and Producer |
| `make up` | Starts the entire Docker Compose infrastructure in the background |
| `make logs` | Tails the logs of the entire stack |
| `make down` | Gracefully shuts down all containers |
| `make clean` | Shuts down containers, wipes all associated volumes, and prunes |

### Viewing the Data
Once you've run `make up`, verify the services have successfully initialized. 
1. Navigate to **Kibana**: [http://localhost:5601](http://localhost:5601)
2. Add a Kibana **Data View** utilizing the index pattern `logs-*` and define the timestamp field.
3. Access the `Discover` tab to view the live streaming log data directly from the Producer service.

---

## 🧠 Key Design Decisions

### Why Kafka instead of writing directly to Elasticsearch?
Writing directly to Elasticsearch from numerous microservices introduces the risk of DDoSing the database during traffic spikes. Kafka provides **backpressure control** and acts as an ingestion buffer. It decouples the data origin from the sink, ensuring the sink (Elasticsearch) only ingests data as fast as it safely can without risking data loss. 

### Partitioning Strategy
Currently, the pipeline uses a standard Hash balancer over the `trace_id` of the log. 
**Trade-off (Throughput vs Ordering):** Hashing by `trace_id` ensures that all logs relating to a single request lifecycle land on the exact same partition. Thus, they are processed in chronological order. This avoids race conditions in log flow reporting but could potentially create "hot partitions" if a specific trace acts abnormally large compared to others.

### Offset Commit Strategy
The consumer implements an **At-Least-Once** semantics model. Offsets are committed only *after* the Elasticsearch Bulk Indexer successfully acknowledges the write. If the Consumer crashes mid-indexing, uncommitted offsets will be pulled again upon restart. **Trade-off**: This prevents data loss but can result in duplicate logs in Elasticsearch during crash scenarios.

### Elasticsearch Indexing Strategy
The consumer uses the Elasticsearch Bulk API, flushing logs either incrementally or when reaching a 5MB buffer. Indices are rolled over daily (`logs-YYYY.MM.DD`). Daily indices prevent single shards from growing indefinitely, simplifying lifecycle data management (e.g., dropping indices older than 30 days is extremely fast compared to deleting targeted rows).

### Trade-offs: Latency vs Durability
We prioritize **durability** over latency. Batching writes via the ES Bulk API and committing offsets post-processing adds minor latency to the logging sink visibility (sub-second delays), but vastly increases the system's ability to survive faults compared to firing and forgetting asynchronously.

---

## 🛣️ Roadmap

- **Phase 1 & 2**: Core Pipeline & ELK Stack Integration ✅
- **Phase 3**: Reliability Engineering (Retry mechanisms, Dead Letter Queues, and Concurrency tuning) 🚧
- **Phase 4**: Observability (Prometheus Metrics & Grafana Alerting dashboards)
- **Phase 5 & 6**: Containerization Scaling & Advanced Features (Rate Limiting, Replicas)
