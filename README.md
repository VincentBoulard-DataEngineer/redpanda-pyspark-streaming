# POC — Real-time Ticket Management Pipeline

## Context

InduTechData has recently migrated to AWS and Redpanda. This Proof of Concept demonstrates a real-time data pipeline for client ticket management, using Redpanda as a streaming platform and PySpark for processing and analysis.

## Architecture

```mermaid
flowchart LR
    subgraph DOCKER["Docker Compose"]

        subgraph INGESTION["Ingestion"]
            PRODUCER["Producer<br>Python + kafka-python"]
            REDPANDA["Redpanda<br>Topic: client_tickets<br>3 partitions"]
        end

        subgraph PROCESSING["Processing"]
            SPARK["PySpark Consumer<br>3 streaming queries"]
        end

        subgraph STORAGE["Storage"]
            POSTGRES[("PostgreSQL<br>• tickets<br>• tickets_by_type<br>• tickets_by_priority")]
            BUFFER["Parquet Buffer<br>(failover)"]
        end

        subgraph EXPORT["Export"]
            EXPORT_SCRIPT["Export Script<br>CSV files"]
        end

        CONSOLE["Redpanda Console<br>Web UI"]

    end

    PRODUCER -->|"JSON tickets<br>(key: client_id)"| REDPANDA
    REDPANDA --> CONSOLE
    REDPANDA -->|"Stream 1: enriched tickets<br>(append mode)"| SPARK
    REDPANDA -->|"Stream 2: by type<br>(complete / state store)"| SPARK
    REDPANDA -->|"Stream 3: by priority<br>(complete / state store)"| SPARK
    SPARK -->|"append"| POSTGRES
    SPARK -->|"overwrite"| POSTGRES
    SPARK -.->|"retry failed<br>→ local buffer"| BUFFER
    BUFFER -.->|"auto replay<br>on next batch"| POSTGRES
    POSTGRES --> EXPORT_SCRIPT
```

## Pipeline Details

### 1. Ingestion (Producer)

The producer generates random client tickets and publishes them to a Redpanda topic (`client_tickets`). Each ticket contains:

| Field          | Type   | Description                    |
|----------------|--------|--------------------------------|
| `ticket_id`    | int    | Unique ticket identifier       |
| `client_id`    | int    | Client identifier (1-200)      |
| `created_at`   | string | ISO 8601 timestamp             |
| `request`      | string | Ticket description             |
| `request_type` | string | Category (6 types)             |
| `priority`     | string | low / medium / high / critical |

Tickets are published with `client_id` as the partition key, ensuring all tickets from the same client land in the same partition.

### 2. Processing (PySpark Consumer)

The consumer runs **3 independent streaming queries**:

**Stream 1 — Enriched tickets** (append mode)

- Parses JSON messages
- Assigns a support team based on request type
- Adds `processed_at` timestamp and `priority_level` (1-4)
- Writes to `tickets` table in PostgreSQL

**Stream 2 — Aggregation by type** (complete mode / state store)

- Cumulative count and average priority per request type
- Writes to `tickets_by_type` table (overwrite)

**Stream 3 — Aggregation by priority** (complete mode / state store)

- Cumulative count and time range per priority level
- Writes to `tickets_by_priority` table (overwrite)

#### Support Team Mapping

| Request Type         | Support Team        |
|----------------------|---------------------|
| Technical incident   | Infrastructure Team |
| Information request  | Customer Service    |
| Complaint            | Quality Assurance   |
| Refund request       | Billing Team        |
| Installation support | Technical Support   |
| Account update       | Account Management  |

#### Resilience

If PostgreSQL is unavailable:

1. Each write is retried 3 times (5s delay between attempts)
2. After 3 failures, data is saved locally as Parquet (buffer)
3. On the next batch, buffered data is automatically replayed to PostgreSQL
4. Aggregation streams use state store: if a write fails, the next batch rewrites the full state automatically

### 3. Export

The export script connects to PostgreSQL and exports aggregation tables (`tickets_by_type`, `tickets_by_priority`) to CSV files.

### 4. Monitoring

- **Redpanda Console**: `http://localhost:8080` — view topics, messages, consumer groups
- **Logs**: `./logs/producer.log`, `./logs/consumer.log`, `./logs/export.log`
- **PostgreSQL**: connect via pgAdmin on `localhost:5432`

## Project Structure

``` text
redpanda-pyspark-streaming/
├── .env.example            # Local environment variables template
├── .env.docker.example     # Docker environment variables template
├── .gitignore
├── docker-compose.yml      # Orchestration
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py         # Ticket generator
├── consumer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── consumer.py         # PySpark streaming consumer
├── export/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── export.py           # CSV export script
├── logs/                   # Application logs
├── checkpoints/            # Spark streaming checkpoints
├── buffer/                 # Parquet failover buffer
└── exports/                # Exported CSV files
```

## Quick Start

### Prerequisites

- Docker Desktop
- (Optional for local dev) Python 3.11+, Java 17+

### Run with Docker (recommended)

```bash
# Copy environment files and set your PostgreSQL password
cp .env.example .env
cp .env.docker.example .env.docker

# Start all services
docker compose up -d --build

# View logs
docker compose logs -f producer consumer

# Export aggregation data to CSV
docker compose run --rm export

# Stop everything
docker compose down
```

### Run locally (development)

```bash
# 1. Start Redpanda only
docker compose up -d redpanda-0 console

# 2. Create topic
docker exec -it redpanda-0 rpk topic create client_tickets --partitions 3 --replicas 1

# 3. Copy .env.example to .env and set your PostgreSQL password
cp .env.example .env

# 4. Install dependencies
pip install kafka-python python-dotenv pyspark py4j

# 5. Run producer (terminal 1)
python producer/producer.py

# 6. Run consumer (terminal 2)
python consumer/consumer.py

# 7. Run export (when needed)
python export/export.py
```

### Simulate PostgreSQL failure

```bash
# Stop PostgreSQL while the consumer is running
docker compose stop postgres

# Watch the consumer logs: retry → buffer
docker compose logs -f consumer

# Restart PostgreSQL
docker compose start postgres

# Watch the consumer logs: automatic replay
```

## Tech Stack

| Component        | Technology       | Version  |
|------------------|------------------|----------|
| Streaming        | Redpanda         | v25.3.10 |
| Processing       | PySpark          | 3.5.0    |
| Database         | PostgreSQL       | 16       |
| Monitoring       | Redpanda Console | v3.5.3   |
| Containerization | Docker Compose   | v2       |
