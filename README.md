# Customer / Order / Product Data Pipeline

A daily ELT pipeline that ingests customer data (Postgres), order data (REST API),
and a product catalog (CSV), applies **SCD2 historical tracking** on the customer
dimension, and produces analytics-ready fact/dim tables — orchestrated by **Airflow**,
transformed with **dbt**, with a **PySpark** job for the heavier product-performance
aggregation.

## Why this architecture

This started from a Coursera project template that asked for Spark + dbt + Airflow
but only scaffolded plain pandas + Airflow. I rebuilt it as a proper **ELT** pipeline:

```
Postgres (customers) ─┐
REST API (orders)     ├─► extractors ─► raw schema (Postgres) ─► dbt ─► PySpark ─► Airflow
CSV (products)        ─┘                                         │
                                                          staging → snapshot (SCD2) → marts
```

- **Extractors are dumb on purpose.** They pull from source and land data untouched
  into a `raw` schema. All business logic lives in dbt, not in Python — this is the
  ELT pattern most modern data teams actually use, versus hand-rolling transforms in
  pandas (the "T" belongs to the tool built for it).
- **SCD2 is a `dbt snapshot`**, not hand-written pandas date-comparison logic. See
  [`dbt_project/snapshots/customers_snapshot.sql`](dbt_project/snapshots/customers_snapshot.sql) —
  dbt diffs each run against the last snapshot and handles new/changed/unchanged
  records automatically, including the "reactivated customer" edge case for free
  (multiple end-dated + one current row per `customer_id` is just what the snapshot
  table naturally contains).
- **PySpark does the join-heavy aggregation** (order line items × products, ranked
  by revenue within category) in
  [`src/spark_jobs/product_performance.py`](src/spark_jobs/product_performance.py) —
  the one place in this pipeline where a distributed engine actually earns its keep.
- **Airflow orchestrates and gates.** `dbt test` sits between `dbt run` and the Spark
  job — if data quality tests fail, the Spark job never runs. Extract tasks run in
  parallel since the three sources are independent.

## Repo layout

```
sql/init_database.sql          Source table + raw schema DDL
.env.example                   Config template (copy to .env)
requirements.txt

src/
  config.py                    Env-var-driven configuration
  pipeline.py                  Extract -> validate -> load orchestration
  extractors/
    db_extractor.py            Postgres, incremental via last_updated watermark
    api_extractor.py           REST API, pagination + retry/backoff
    file_extractor.py          CSV, schema validation + row-level QA
  loaders/
    raw_loader.py               Writes into raw.* (atomic per-batch)
    validators.py               Pre-load data quality checks
  spark_jobs/
    product_performance.py      PySpark join + aggregation + window ranking
  utils/
    logging_config.py, retry.py

dbt_project/
  models/staging/               Cleaned 1:1 views over raw.* + schema tests
  snapshots/customers_snapshot.sql   SCD2 for customers
  models/marts/                 dim_customers, fct_daily_orders

airflow/dags/data_pipeline_dag.py   Daily DAG wiring it all together

tests/                          pytest unit tests (extractors, validators, Spark job)
```

## Setup

1. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

2. **Set up Postgres**
   ```bash
   psql -U postgres -f sql/init_database.sql
   ```

3. **Configure environment**
   ```bash
   cp .env.example .env
   # edit .env with real values
   ```

4. **Run the extract/load stage locally**
   ```bash
   python -m src.pipeline
   ```

5. **Run dbt**
   ```bash
   cp dbt_project/profiles.yml.example ~/.dbt/profiles.yml
   cd dbt_project
   dbt deps
   dbt snapshot   # builds SCD2 customer history
   dbt run        # builds staging + mart models
   dbt test       # runs data quality gate
   ```

6. **Run the Spark job**
   ```bash
   spark-submit src/spark_jobs/product_performance.py \
     --jdbc-url jdbc:postgresql://localhost:5432/analytics \
     --db-user pipeline_user --db-password secure_password \
     --output-path data/output/product_performance
   ```

7. **Run Airflow** (see `Airflow Configuration Guide` for full local setup)
   ```bash
   airflow db init
   airflow users create --username admin --password admin --role Admin \
     --firstname Admin --lastname User --email admin@example.com
   airflow webserver --port 8080 &
   airflow scheduler &
   # then place airflow/dags/data_pipeline_dag.py on your DAGS_FOLDER
   ```

## Testing

## SCD2 in action

Before: 5 customers, all current (`dbt_valid_to` is null for every row).

![SCD2 before update](docs/screenshots/scd2-before.png)

After updating Bob's email in the source system and re-running the pipeline:
his original row is closed out with a real `dbt_valid_to` timestamp, and a
new current row is inserted — full history preserved, nothing overwritten.

![SCD2 after update](docs/screenshots/scd2-after.png)

```bash
pytest tests/
```

Covers: data quality validator logic, CSV schema/row validation, API pagination
and retry-with-backoff (mocked, no live network calls), and the Spark
transformation function (pure function, tested against small local DataFrames).

## Design notes / trade-offs

- **Incremental extraction** uses a `last_updated` watermark read from
  `raw.pipeline_runs` (the timestamp of the last *successful* run of that stage),
  so a failed run doesn't advance the watermark and lose data.
- **Checkpointing / resume-from-failure** is handled by Airflow's task-level retry
  plus each extractor writing to `raw.pipeline_runs`: if `extract_orders` fails,
  Airflow retries only that task — `extract_customers` and `extract_products`
  don't get re-run.
- **Data quality has two layers**: `DataValidator` catches issues in Python before
  data is loaded into `raw` (null rates, duplicates), and dbt tests catch issues
  after transformation (referential integrity between staging models, accepted
  values, uniqueness). Failing either layer is a real pipeline gate.
- **Batch size** is configurable via `BATCH_SIZE` and used consistently by the
  Postgres/CSV extractors' chunked reads.

## What I'd add with more time

- A proper `docker-compose.yml` (Postgres + Airflow) so the whole thing runs with
  one command instead of local installs.
- Great Expectations or dbt's `elementary` package for a nicer data quality
  dashboard instead of print statements.
- Deploying the Spark job to a real cluster (EMR/Databricks) instead of local mode.
