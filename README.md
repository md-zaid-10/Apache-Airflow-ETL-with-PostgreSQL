# 🚀 Airflow ETL Pipeline with PostgreSQL & NASA API

✨ An end-to-end ETL pipeline built with **Apache Airflow**, **Docker**, **PostgreSQL** and **NASA's APOD API** ✨
<br>
**Extract • Transform • Load • Orchestrate**: a fully automated daily data workflow

![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-13-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Astro CLI](https://img.shields.io/badge/Astro%20CLI-6E40C9?style=for-the-badge)
![NASA API](https://img.shields.io/badge/NASA%20APOD%20API-E03C31?style=for-the-badge&logo=nasa&logoColor=white)

---

## 🌟 Overview

This project is an **ETL (Extract, Transform, Load) pipeline** orchestrated with **Apache Airflow 3**.

Every day, the pipeline fetches the **Astronomy Picture of the Day (APOD)** from NASA's API, picks out the useful fields, and stores them as a structured record in a **PostgreSQL** database. Airflow and Postgres both run in **Docker containers**, so the environment is isolated and easy to reproduce on any machine.

It covers the core parts of a real data engineering workflow: **API ingestion**, **transformation logic**, **database loading** and **orchestration with an Airflow DAG**.

---

## 🎯 Project Objectives

✔️ Build an automated ETL pipeline with Apache Airflow
✔️ Pull data from an external REST API
✔️ Transform the API response with Python
✔️ Load structured data into PostgreSQL
✔️ Use Docker for a reproducible environment
✔️ Use Airflow hooks, operators, the TaskFlow API and DAG dependencies

---

## 🧩 Core Components

### 🌀 Apache Airflow (Orchestration)
- Defines the ETL workflow as a **DAG** (`nasa_apod_postgres`)
- Schedules it to run **daily**
- Controls the **order** in which tasks run
- Provides a UI for **monitoring runs and reading task logs**

### 🌌 NASA APOD API (Data Source)
- Endpoint: `https://api.nasa.gov/planetary/apod`
- Returns a JSON object with the day's **title**, **explanation**, **image URL**, **date** and **media type**
- The API key is stored in an **Airflow connection**, never in the code

### 🐘 PostgreSQL (Data Storage)
- Stores the transformed APOD records in the `apod_data` table
- Runs in a **Docker container** (`postgres_db`)
- Uses a **Docker volume** (`postgres_data`) so data survives restarts
- Accessed from Airflow through **`PostgresHook`**

### 🐳 Docker & Astro CLI
- The **Astro CLI** runs Airflow locally in Docker (Astro Runtime 3.4)
- **Docker Compose** runs the PostgreSQL database
- Both give the same setup on every machine

---

## 🔄 ETL Workflow: Step by Step

```
 ┌──────────────┐     ┌──────────────┐     ┌─────────────────────┐     ┌───────────────────────┐
 │ create_table │ ──► │ extract_apod │ ──► │ transform_apod_data │ ──► │ load_data_to_postgres │
 └──────────────┘     └──────────────┘     └─────────────────────┘     └───────────────────────┘
    PostgresHook        HttpOperator              @task                   @task + PostgresHook
```

### 0️⃣ Prepare: create the table
- Task: `create_table` (TaskFlow `@task`)
- Connects to Postgres with `PostgresHook` (connection `my_postgres_connection`)
- Runs `CREATE TABLE IF NOT EXISTS`, so the first run creates the table and later runs skip this step

```sql
CREATE TABLE IF NOT EXISTS apod_data (
    id          SERIAL PRIMARY KEY,
    title       VARCHAR(255),
    explanation TEXT,
    url         TEXT,
    date        DATE,
    media_type  VARCHAR(50)
);
```

### 1️⃣ Extract: fetch data from NASA
- Task: `extract_apod` (`HttpOperator`)
- Sends a **GET** request to `planetary/apod` using the `nasa_api` connection
- Reads the API key from the connection's extras: `{{ conn.nasa_api.extra_dejson.api_key }}`
- Converts the response to **JSON** and passes it to the next task through **XCom**

Example response from NASA:
```json
{
  "title": "The Horsehead Nebula",
  "explanation": "One of the most recognizable nebulae in the sky...",
  "url": "https://apod.nasa.gov/apod/image/...",
  "date": "2026-12-19",
  "media_type": "image",
  "hdurl": "...",
  "service_version": "v1"
}
```

### 2️⃣ Transform: keep what matters
- Task: `transform_apod_data` (TaskFlow `@task`)
- Takes the raw JSON from the extract step
- Keeps only the five fields the table needs: `title`, `explanation`, `url`, `date`, `media_type`
- Fills in an empty value for any field that's missing, so the load step doesn't fail

### 3️⃣ Load: save to PostgreSQL
- Task: `load_data_to_postgres` (TaskFlow `@task`)
- Connects with `PostgresHook`
- Inserts the record with a **parameterized** `INSERT` query, which keeps the values safe from SQL injection

```sql
INSERT INTO apod_data (title, explanation, url, date, media_type)
VALUES (%s, %s, %s, %s, %s);
```

---

## ⏰ Scheduling & Automation

- 📅 Runs on a **daily** schedule (`@daily`)
- ⏭️ `catchup=False`: missed past days aren't backfilled
- 🔗 Task order: **Create Table → Extract → Transform → Load**
- 📊 Every run and its task logs can be viewed in the Airflow UI

---

## 📁 Project Structure

```
.
├── dags/
│   └── etl.py              # The nasa_apod_postgres DAG
├── tests/dags/             # Example DAG tests (Astro template)
├── include/                # Extra files for DAGs
├── plugins/                # Custom Airflow plugins
├── .astro/                 # Astro CLI configuration
├── Dockerfile              # Astro Runtime image
├── docker-compose.yaml     # PostgreSQL database for the pipeline's data
├── requirements.txt        # Python dependencies (Airflow providers)
├── packages.txt            # System-level packages
├── airflow_settings.yaml   # Local-only connections & variables (gitignored)
├── .gitignore
├── .dockerignore
└── README.md
```

---

## 🚀 Getting Started

### ✅ Prerequisites
- 🐳 [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- 🛠️ [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli)
- 🔑 A free NASA API key from [api.nasa.gov](https://api.nasa.gov/)

### 1️⃣ Clone the repository
```bash
git clone <your-repo-url>
cd ETL_Pipeline
```

### 2️⃣ Start the PostgreSQL database
```bash
docker compose up -d
```
This starts the `postgres_db` container on port `5432`.

### 3️⃣ Start Airflow
Astro runs its own Postgres for Airflow's metadata, and by default that also uses port `5432`. Move it to another port first so the two don't clash:
```bash
astro config set postgres.port 5433
astro dev start
```

### 4️⃣ Open the Airflow UI
🌐 **URL:** [http://localhost:8080](http://localhost:8080)

### 5️⃣ Add the Airflow connections
Go to **Admin → Connections** and create:

**🌌 `nasa_api`**

| Field | Value |
|---|---|
| Connection ID | `nasa_api` |
| Connection Type | `HTTP` |
| Host | `https://api.nasa.gov` |
| Extra | `{"api_key": "<your_nasa_api_key>"}` |

**🐘 `my_postgres_connection`**

| Field | Value |
|---|---|
| Connection ID | `my_postgres_connection` |
| Connection Type | `Postgres` |
| Host | `host.docker.internal` |
| Database | `postgres` |
| Login | `postgres` |
| Password | `postgres` |
| Port | `5432` |

💡 You can also define both connections in `airflow_settings.yaml`, which Astro loads on `astro dev start`. That file is gitignored, so your API key stays out of the repository.

### 6️⃣ Run the pipeline
Find **`nasa_apod_postgres`** in the Airflow UI, **unpause** it, and click **Trigger**.

### 7️⃣ Check the loaded data
```bash
docker exec -it postgres_db psql -U postgres -c "SELECT id, title, date, media_type FROM apod_data;"
```
Or connect a database client such as **DBeaver** to `localhost:5432` with the credentials above.

---

## 🛑 Stopping Everything

```bash
astro dev stop
docker compose down        # add -v to also delete the stored data
```

---

## 🔐 Notes

- ⚠️ The Postgres credentials in `docker-compose.yaml` (`postgres` / `postgres`) are for **local development only**.
- 🔑 Never commit API keys. Keep them in Airflow connections or in the gitignored `airflow_settings.yaml`.
