# NASA APOD ETL Pipeline with Apache Airflow and PostgreSQL

![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-13-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Astro CLI](https://img.shields.io/badge/Astro%20CLI-6E40C9?style=for-the-badge)
![NASA API](https://img.shields.io/badge/NASA%20APOD%20API-E03C31?style=for-the-badge&logo=nasa&logoColor=white)

An ETL (Extract, Transform, Load) pipeline built with **Apache Airflow 3**. Once a day it pulls NASA's [Astronomy Picture of the Day (APOD)](https://api.nasa.gov/) from its API, keeps the fields that matter, and stores them in a **PostgreSQL** database. Airflow and Postgres both run in Docker, so the setup is isolated and easy to reproduce.

## How it works

```
NASA APOD API  ──►  extract_apod  ──►  transform_apod_data  ──►  load_data_to_postgres  ──►  PostgreSQL
                   (HttpOperator)        (@task)                   (@task + PostgresHook)
```

The DAG `nasa_apod_postgres` runs daily (`@daily`, no catchup) and has four tasks:

| Task | What it does |
|---|---|
| `create_table` | Creates the `apod_data` table in Postgres if it doesn't exist yet. |
| `extract_apod` | Calls `https://api.nasa.gov/planetary/apod` with `HttpOperator` and returns the JSON response. The API key is read from the Airflow connection, not hard-coded. |
| `transform_apod_data` | Keeps `title`, `explanation`, `url`, `date` and `media_type` from the response. |
| `load_data_to_postgres` | Inserts the record into `apod_data` using `PostgresHook`. |

Task order: `create_table → extract_apod → transform_apod_data → load_data_to_postgres`

### Table schema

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

## Tech stack

- **Apache Airflow 3**, run locally with the [Astro CLI](https://www.astronomer.io/docs/astro/cli/overview) (Astro Runtime 3.4)
- **PostgreSQL 13** in Docker
- Airflow providers: `apache-airflow-providers-http`, `apache-airflow-providers-postgres`
- **Docker** / Docker Compose

## Project structure

```
.
├── dags/
│   └── etl.py              # The nasa_apod_postgres DAG
├── tests/dags/             # Example DAG tests (Astro template)
├── include/                # Extra files for the DAGs (empty)
├── plugins/                # Custom Airflow plugins (empty)
├── Dockerfile              # Astro Runtime image
├── docker-compose.yaml     # Postgres database for the pipeline's data
├── requirements.txt        # Python packages (Airflow providers)
├── packages.txt            # OS packages (empty)
└── airflow_settings.yaml   # Local-only connections and variables (gitignored)
```

## Getting started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli)
- A free NASA API key from [api.nasa.gov](https://api.nasa.gov/)

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd ETL_Pipeline
```

### 2. Start the Postgres database

```bash
docker compose up -d
```

This starts a container called `postgres_db` on port `5432`. Its data is kept in the `postgres_data` volume, so it survives restarts.

### 3. Start Airflow

Astro runs its own Postgres for Airflow's metadata, and by default that also uses port `5432`. Move it to another port first so the two don't clash:

```bash
astro config set postgres.port 5433
astro dev start
```

When it's up, open the Airflow UI at [http://localhost:8080](http://localhost:8080).

### 4. Create the Airflow connections

In the Airflow UI, go to **Admin → Connections** and add these two connections:

**`nasa_api`**, for the NASA API

| Field | Value |
|---|---|
| Connection ID | `nasa_api` |
| Connection Type | `HTTP` |
| Host | `https://api.nasa.gov` |
| Extra | `{"api_key": "<your_nasa_api_key>"}` |

**`my_postgres_connection`**, for the Postgres database

| Field | Value |
|---|---|
| Connection ID | `my_postgres_connection` |
| Connection Type | `Postgres` |
| Host | `host.docker.internal` |
| Database | `postgres` |
| Login | `postgres` |
| Password | `postgres` |
| Port | `5432` |

You can also define both connections in `airflow_settings.yaml`, which Astro loads on `astro dev start`. That file is gitignored, so your API key stays out of the repository.

### 5. Run the DAG

In the Airflow UI, find `nasa_apod_postgres`, unpause it, and trigger a run.

### 6. Check the data

```bash
docker exec -it postgres_db psql -U postgres -c "SELECT id, title, date, media_type FROM apod_data;"
```

You can also connect a database client such as DBeaver to `localhost:5432` with the credentials above.

## Stopping everything

```bash
astro dev stop
docker compose down        # add -v to also delete the stored data
```

## Notes

- The Postgres credentials in `docker-compose.yaml` (`postgres` / `postgres`) are for local development only. Change them before using this anywhere else.
- Don't commit API keys. Keep them in Airflow connections or in the gitignored `airflow_settings.yaml`.
