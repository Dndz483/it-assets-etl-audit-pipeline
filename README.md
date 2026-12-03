🌐 [Leer en Español](README.es.md)

# IT Assets ETL & Audit Pipeline

Automated data ingestion, validation, and database auditing pipeline built with **Python** and **PostgreSQL**. Designed to simulate real-world IT asset management workflows where incoming CSV files contain corrupted, duplicate, or out-of-policy records that must be isolated without breaking production integrity.

---

## Architecture & Workflow

```text
[Raw CSV Data] 
      │
      ▼  (SHA-256 Checksum & Batch Registration)
[Python ETL Engine] ──► Invalid Rows ──► [quarantine_records]
      │
      ▼  (ACID Upsert Transaction)
[it_assets (Production)] ──► PL/pgSQL Trigger ──► [audit_logs (JSONB)]
```

### Project Structure

```text
it-assets-etl-audit-pipeline/
├── data/
│   └── raw_assets.csv             # Sample dataset with valid and corrupted records
├── database/
│   ├── 01_schema.sql              # Relational schema, constraints, and indexes
│   └── 02_triggers_and_views.sql  # PL/pgSQL JSONB audit triggers and KPI views
├── src/
│   ├── etl_pipeline.py            # Transactional extraction, validation, and load script
│   └── health_check.py            # Operational monitoring and SLA diagnostic tool
├── logs/                          # Execution and health check logs (ignored in Git)
├── .env.example                   # Environment variables template
├── .gitignore
├── requirements.txt
├── README.md
└── README.es.md
```

---

## Key Technical Features

* **Data Quarantine Pattern:** Invalid records (missing serials, negative costs, invalid statuses, or in-batch duplicates) are diverted to `quarantine_records` with explicit error reasons while valid records proceed to production.
* **File Integrity & Traceability:** Every ingestion calculates a `SHA-256` hash of the source file and tracks batch metrics (`total_rows`, `valid_rows`, `quarantined_rows`) in `etl_batches`.
* **Automated Database Auditing:** A PostgreSQL `AFTER INSERT OR UPDATE OR DELETE` trigger captures row-level changes (`OLD` vs. `NEW`) in `JSONB` format inside `audit_logs`.
* **ACID Transactions & Idempotency:** Uses `ON CONFLICT (serial_number) DO UPDATE` inside atomic transactions (`COMMIT` / `ROLLBACK`) to prevent partial loads on failure.
* **Operational Health Monitoring:** Includes `health_check.py` to verify database latency, table disk usage (`pg_total_relation_size`), and data quality SLA compliance.

---

## Setup & Execution

### 1. Database Initialization (PostgreSQL)
Create a database named `it_assets_db` and execute the SQL scripts in order:
```bash
psql -U postgres -d it_assets_db -f database/01_schema.sql
psql -U postgres -d it_assets_db -f database/02_triggers_and_views.sql
```

### 2. Python Environment Setup
```bash
python -m venv venv
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
# Linux/macOS:
# source venv/bin/activate

pip install -r requirements.txt
```

### 3. Configure Environment Variables
Copy `.env.example` to `.env` and fill in your PostgreSQL credentials:
```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=it_assets_db
DB_USER=postgres
DB_PASSWORD=your_password
```

### 4. Run Pipeline & Health Check
```bash
python src/etl_pipeline.py
python src/health_check.py
```

---

## Monitoring Queries

```sql
-- Check batch ingestion quality rates
SELECT * FROM vw_batch_quality_summary;

-- Inspect rejected records and root causes
SELECT batch_id, error_reason, raw_payload FROM quarantine_records;

-- Review JSONB audit trail for asset updates
SELECT record_identifier, operation, old_data, new_data, changed_at FROM audit_logs;
```