# Flight Ops Medallion Pipeline (Airflow + Snowflake)

An end-to-end ETL data pipeline orchestrated with **Apache Airflow** (via Docker Compose) that ingests live aircraft state data from the **OpenSky Network API**, processes it through a **Medallion Architecture** (`Bronze → Silver → Gold`), and upserts aggregated flight metrics into **Snowflake**.

## Architecture

```mermaid
flowchart LR
    API["<b>OpenSky Network API</b><br/>REST • Live Aircraft States<br/>/api/states/all"]

    subgraph AIRFLOW["Apache Airflow 2.9.3  •  DAG: flights_ops_medallion_pipe  •  */30 * * * *"]
        direction LR
        B["<b>BRONZE</b><br/>bronze_ingest<br/>Raw JSON Snapshots<br/>flights_&#60;ts&#62;.json"]
        S["<b>SILVER</b><br/>silver_transform<br/>Parse 17 Fields • pandas<br/>flights_silver.csv"]
        G["<b>GOLD</b><br/>gold_layer<br/>Country Aggregations<br/>flights_gold.csv"]
        B -->|"XCom"| S -->|"XCom"| G
    end

    subgraph SNOW["Snowflake Cloud Warehouse"]
        direction TB
        SF["<b>FLIGHTS.FLIGHTS_SCHEMA</b><br/>FLIGHT_TABLE<br/>Idempotent MERGE Upsert"]
        DASH["<b>Flights Dashboard</b><br/>Active Flights • Top 5 Countries<br/>Total Flights & Avg Velocity"]
        SF -->|"SQL Query"| DASH
    end

    subgraph INFRA["Docker Compose Infrastructure"]
        direction LR
        PG["PostgreSQL 15<br/>Metadata DB"] --- WS["Airflow Webserver<br/>:8080"] --- SC["Airflow Scheduler<br/>+ Shared Volumes"]
    end

    API -->|"Every 30 min"| B
    G -->|"XCom + MERGE"| SF
    INFRA -.->|"Runs"| AIRFLOW

    classDef api fill:#0f2942,stroke:#38bdf8,stroke-width:2px,color:#f8fafc
    classDef bronze fill:#3b2314,stroke:#d97706,stroke-width:2px,color:#fef3c7
    classDef silver fill:#1e293b,stroke:#cbd5e1,stroke-width:2px,color:#f1f5f9
    classDef gold fill:#3b2f0b,stroke:#eab308,stroke-width:2px,color:#fef9c3
    classDef snow fill:#0c2d48,stroke:#29b5e8,stroke-width:2px,color:#e0f2fe
    classDef dash fill:#102a43,stroke:#29b5e8,stroke-width:2px,color:#e0f2fe
    classDef infra fill:#111827,stroke:#475569,stroke-width:1px,color:#cbd5e1

    class API api
    class B bronze
    class S silver
    class G gold
    class SF snow
    class DASH dash
    class PG,WS,SC infra

    style AIRFLOW fill:#0d1f26,stroke:#14b8a6,stroke-width:2px,stroke-dasharray: 6 4,color:#99f6e4
    style SNOW fill:#0b192c,stroke:#29b5e8,stroke-width:2px,stroke-dasharray: 6 4,color:#7dd3fc
    style INFRA fill:#0b1020,stroke:#334155,stroke-width:1px,color:#94a3b8
```

The DAG (`flights_ops_medallion_pipe`) runs every **30 minutes** (`*/30 * * * *`) with `catchup=False`:

```
bronze_ingest >> silver_transform >> gold_layer >> snowflake_load
```

| Layer | Script | Output | Description |
| :--- | :--- | :--- | :--- |
| **Bronze** | `scripts/bronze_layer.py` | `data/bronze/flights_<timestamp>.json` | Fetches live flight states from `https://opensky-network.org/api/states/all` and stores the raw JSON payload. |
| **Silver** | `scripts/silver_layer.py` | `data/silver/flights_silver_<ds_nodash>.csv` | Parses the 17 OpenSky state fields and selects `icao24`, `origin_country`, `velocity`, and `on_ground`. |
| **Gold** | `scripts/gold_layer.py` | `data/gold/flights_gold_<ds_nodash>.csv` | Aggregates by `origin_country` (`total_flights`, `avg_velocity`, `on_ground`). |
| **Snowflake** | `scripts/snowflake_implement.py` | `FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE` | Upserts each execution window (`WINDOW_START`, `ORIGIN_COUNTRY`) into Snowflake via `MERGE`. |

Task outputs (file paths) are passed between steps using Airflow XCom (`bronze_file`, `silver_file`, `gold_file`).

## Project Structure

```text
.
├── dags/
│   └── flight-pipeline.py         # Airflow DAG definition
├── scripts/
│   ├── bronze_layer.py            # API ingestion to raw JSON
│   ├── silver_layer.py            # JSON parsing & column selection to CSV
│   ├── gold_layer.py              # Country-level aggregations to CSV
│   └── snowflake_implement.py     # Snowflake MERGE loader
├── docker-compose.yml             # Postgres 15 + Airflow 2.9.3 services
├── .env.example                   # Environment variable template
└── .gitignore                     # Ignores .env, data/, logs/, and __pycache__/
```

*(Runtime directories `data/`, `logs/`, and `plugins/` are mounted by Docker Compose and excluded from Git.)*

## Tech Stack

- **Orchestration:** Apache Airflow `2.9.3`
- **Metadata DB:** PostgreSQL `15`
- **Data Warehouse:** Snowflake (`snowflake-connector-python`)
- **Processing:** Python, `pandas`, `requests`
- **Containerization:** Docker & Docker Compose
- **Data Source:** [OpenSky Network REST API](https://opensky-network.org/api/states/all)

## Setup & Usage

### 1. Clone the repository

```bash
git clone https://github.com/<your-username>/flight-medallion-airflow-snowflake.git
cd flight-medallion-airflow-snowflake
```

### 2. Configure environment variables

Copy `.env.example` to `.env` and update the credentials:

```bash
cp .env.example .env
```

Required variables:
- `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`
- `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_FIRSTNAME`, `AIRFLOW_ADMIN_LASTNAME`, `AIRFLOW_ADMIN_EMAIL`, `AIRFLOW_ADMIN_PASSWORD`

### 3. Prepare Snowflake table

Create the target database, schema, and table in Snowflake matching the `MERGE` statement in `scripts/snowflake_implement.py`:

```sql
CREATE DATABASE IF NOT EXISTS FLIGHTS;
CREATE SCHEMA IF NOT EXISTS FLIGHTS.FLIGHTS_SCHEMA;

CREATE TABLE IF NOT EXISTS FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE (
    WINDOW_START TIMESTAMP,
    ORIGIN_COUNTRY VARCHAR,
    TOTAL_FLIGHTS INTEGER,
    AVG_VELOCITY FLOAT,
    ON_GROUND INTEGER,
    LOAD_TIME TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);
```

### 4. Start Airflow with Docker Compose

```bash
docker compose up -d
```

Once initialized, open the Airflow UI at [http://localhost:8080](http://localhost:8080) and sign in with the admin credentials defined in `.env`.

> **Note:** Make sure the Python dependencies used by the scripts (`snowflake-connector-python`, `pandas`, `requests`) are installed in your Airflow container environment before running the `snowflake_load` task.

### 5. Configure the Snowflake connection in Airflow

In the Airflow UI, go to **Admin → Connections** and create a connection with:

- **Connection Id:** `flight_snowflake`
- **Connection Type:** `Snowflake` (or `Generic`)
- **Login:** your Snowflake username
- **Password:** your Snowflake password
- **Extra (JSON):**

```json
{
  "account": "<your_snowflake_account>",
  "warehouse": "<your_warehouse>",
  "role": "<your_role>"
}
```

### 6. Run the DAG

1. Find `flights_ops_medallion_pipe` in the Airflow UI.
2. Unpause the toggle to enable the 30-minute schedule, or click **Trigger DAG** for a manual run.
3. Verify rows in Snowflake:

```sql
SELECT *
FROM FLIGHTS.FLIGHTS_SCHEMA.FLIGHT_TABLE
ORDER BY WINDOW_START DESC, TOTAL_FLIGHTS DESC
LIMIT 20;
```

## Notes

- **Idempotency:** The Snowflake load uses `MERGE` on `(WINDOW_START, ORIGIN_COUNTRY)`, so re-running the same execution window updates existing rows instead of creating duplicates.
- **File naming:** Silver and gold outputs are keyed by `ds_nodash` (`YYYYMMDD`), so multiple runs on the same day overwrite that day's silver/gold CSV files while bronze files keep a unique UTC timestamp (`YYYYMMDDHHMMSS`).
- **Rate limits:** Unauthenticated requests to the OpenSky Network API are subject to rate limits; consider increasing the DAG schedule interval if you hit HTTP 429 responses.
- **Secrets:** Never commit `.env` or Snowflake credentials to version control.
