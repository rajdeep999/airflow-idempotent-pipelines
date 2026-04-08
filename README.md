# Idempotent Airflow Pipelines

Companion repository for the five-part Medium series on building production-grade Airflow pipelines. Each article introduces one failure mode, breaks it deliberately, then fixes it with a concrete pattern you can run locally.

**Series theme:** What happens at 2 AM when you're not there?

---

## Articles

| Article | Pattern | What breaks without it |
|---------|---------|----------------------|
| 1 | Airflow macros over `datetime.now()` | Backfills stamp today's date on historical runs |
| 2 | Staging + atomic swap | Partial writes survive retries as duplicate rows |
| 3 | Write-Audit-Publish (WAP) | Corrupted data loads silently, passes row count checks |
| 4 | Outbox + idempotency keys | Retries duplicate CRM records and spam Slack |
| 5 | Circuit breaker + DataHealthSensor | Downstream DAGs consume bad upstream data without knowing |

---

## Prerequisites

- [Astro CLI](https://docs.astronomer.io/astro/cli/install-cli)
- Docker Desktop
- Python 3.9+

---

## Local setup

```bash
git clone <repo-url>
cd idempotent-airflow-pipelines
astro dev start
```

The Astro CLI starts Airflow, Postgres, and a local scheduler. The Airflow UI is available at `http://localhost:8080` (default credentials: `admin` / `admin`).

**Warehouse connection**

The `postgres_warehouse` connection is pre-configured in `airflow_settings.yaml` and loaded automatically by the Astro CLI on `astro dev start`. No manual setup needed.

---

## Repository structure

```
.
├── dags/
│   ├── article_1/
│   │   ├── fx_rates_naive.py               # break it — datetime.now() trap
│   │   └── fx_rates_naive_idempotent.py    # fix it  — data_interval_start + ON CONFLICT
│   ├── article_2/
│   │   ├── fx_rates_broken.py              # break it — row-by-row commit, no atomicity
│   │   └── fx_rates_idempotent.py          # fix it  — staging + atomic swap
│   ├── article_3/
│   │   ├── fx_rates_wap_broken.py          # break it — no audit gate
│   │   ├── fx_rates_wap.py                 # fix it  — Write-Audit-Publish
│   │   └── fx_rates_wap_v2.py              # fix it  — WAP via factory
│   ├── article_4/
│   │   ├── crm_sync_broken.py              # break it — unprotected side effects
│   │   └── crm_sync_idempotent.py          # fix it  — outbox + idempotency keys
│   └── article_5/
│       ├── fx_rates_cb_broken.py           # break it — no distribution check
│       ├── fx_rates_cb_dag.py              # fix it  — WAP + circuit breaker
│       ├── revenue_daily_dag.py            # verify it — downstream with DataHealthSensor
│       └── sensor_factory.py              # config-driven sensor generation
│
├── include/
│   ├── helpers.py                          # deterministic FX fetch, shared across articles 1–3
│   ├── helpers_article_5.py               # clean + corrupted fetch for article 5
│   ├── mock_api.py                         # MockCRMAPI and simulate_slack_alert
│   ├── db.py                               # PostgresHook wrappers
│   ├── fx_checks.py                        # reusable WAP quality checks (article 3)
│   ├── wap_factory.py                      # WAP TaskGroup factory (article 3)
│   ├── quality_checks.py                   # composable checks with threshold_config (article 5)
│   ├── circuit_breaker.py                  # pipeline_registry state transitions (article 5)
│   ├── data_health_sensor.py               # custom BaseSensorOperator (article 5)
│   └── sql/
│       ├── init_tables.sql                 # article 1–2 schema
│       ├── init_article_3.sql              # article 3 schema + seed data
│       ├── init_article_4.sql              # article 4 schema
│       └── init_article_5.sql              # article 5 schema + pipeline_registry seed
│
└── tests/
    ├── conftest.py                         # warehouse_cursor fixture
    └── test_idempotency.py                # idempotency regression test for article 1
```

---

## Running the exercises

Each article follows the same three-step structure.

**Step 1 — initialise the schema**

```bash
astro dev bash
psql postgresql://warehouse:warehouse@host.docker.internal:5433/warehouse \
  -f include/sql/init_article_<N>.sql
```

Run the init file for the article you're working on. If you're starting fresh from Article 3 or later without having run earlier articles, each init file is self-contained.

**Step 2 — trigger the broken DAG**

In the Airflow UI, enable and trigger `fx_rates_<article>_broken` (or equivalent). Query the target table to observe the failure mode.

**Step 3 — trigger the fixed DAG**

Enable and trigger the fixed DAG. Re-run it to verify idempotency — the result should be identical to the first run.

---

## Triggering Article 5 with corruption

Article 5's fixed DAG accepts a runtime parameter to toggle the vendor corruption:

```
Airflow UI -> fx_rates_cb_dag -> Trigger DAG -> Advanced Options -> Config JSON
```

```json
{ "corrupt": true }
```

This loads full country names (`"United States"`) instead of ISO codes (`"US"`). The distribution check in `quality_checks.py` trips the circuit breaker. The downstream `revenue_daily_dag` sensor will reschedule until the circuit closes.

To recover:

```json
{ "corrupt": false }
```

A clean run closes the breaker and the sensor unblocks automatically.

---

## Running tests

```bash
astro dev bash
```

**Article 1**
```bash
pytest tests/article_1/test_idempotency.py -v -p no:cacheprovider
```

Tests connect to the local warehouse via `AIRFLOW_CONN_POSTGRES_WAREHOUSE`. The `conftest.py` fixture sets this automatically for the test session.

---

## Design decisions

**Single incremental repo.** Each article extends the same codebase rather than starting fresh. `include/helpers.py` grows from Article 1 through Article 3. The SQL init files are additive. This mirrors how production codebases actually evolve.

**Deterministic fetch functions.** `fetch_rates()` seeds rates from an md5 hash of `(currency, date)`. Same date always produces the same rows. This makes verify-it queries meaningful — you know the correct output before running anything.

**Astro CLI with local Postgres.** All exercises run entirely locally. No cloud credentials, no external APIs, no cost. `mock_api.py` simulates CRM and Slack side effects.

**`mode='reschedule'` on all sensors.** The `DataHealthSensor` releases its worker slot between pokes. In `poke` mode, 15 downstream DAGs waiting on a RED upstream consume 15 worker slots doing nothing. Reschedule mode costs zero compute while sleeping.

**threshold_config in pipeline_registry.** Article 5 quality check thresholds live in the database, not in code. Changing a threshold is an `UPDATE`, not a deployment.