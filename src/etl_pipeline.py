import csv
import hashlib
import logging
import os
import sys
from dotenv import load_dotenv
import psycopg2

# Cargar variables de entorno
load_dotenv()

# Configurar sistema de logs (archivo + consola)
os.makedirs("logs", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("logs/pipeline.log", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)

VALID_STATUSES = {"ACTIVE", "MAINTENANCE", "RETIRED"}


def calculate_sha256(file_path):
    sha256 = hashlib.sha256()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            sha256.update(chunk)
    return sha256.hexdigest()


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST"),
        port=os.getenv("DB_PORT"),
        dbname=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
    )


def validate_row(row, seen_serials):
    serial = row.get("serial_number", "").strip()
    asset_type = row.get("asset_type", "").strip()
    brand = row.get("brand", "").strip()
    location = row.get("assigned_location", "").strip()
    status = row.get("status", "").strip().upper()

    if not serial:
        return False, "Missing serial_number"
    if serial in seen_serials:
        return False, f"Duplicate serial_number in batch: {serial}"
    if not asset_type or not brand or not location:
        return False, "Missing required descriptive fields"

    try:
        cost = float(row.get("purchase_cost", 0))
        if cost < 0:
            return False, f"Negative purchase_cost: {cost}"
    except ValueError:
        return False, f"Invalid numeric format for purchase_cost: {row.get('purchase_cost')}"

    if status not in VALID_STATUSES:
        return False, f"Invalid status '{status}'. Allowed: {VALID_STATUSES}"

    return True, None


def run_etl(csv_path):
    if not os.path.exists(csv_path):
        logging.error(f"Source file not found: {csv_path}")
        return

    file_name = os.path.basename(csv_path)
    file_hash = calculate_sha256(csv_path)
    logging.info(f"Starting ETL for {file_name} | SHA-256: {file_hash}")

    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()

        # 1. Registrar inicio del lote
        cur.execute(
            """
            INSERT INTO etl_batches (file_name, file_sha256, status)
            VALUES (%s, %s, 'RUNNING')
            RETURNING batch_id;
            """,
            (file_name, file_hash),
        )
        batch_id = cur.fetchone()[0]
        conn.commit()

        total_rows = 0
        valid_rows = 0
        quarantined_rows = 0
        seen_serials = set()

        # 2. Procesar filas dentro de una transacción ACID
        with open(csv_path, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                total_rows += 1
                is_valid, error_reason = validate_row(row, seen_serials)

                if not is_valid:
                    quarantined_rows += 1
                    logging.warning(f"Row {total_rows} quarantined: {error_reason}")
                    cur.execute(
                        """
                        INSERT INTO quarantine_records (batch_id, raw_payload, error_reason)
                        VALUES (%s, %s, %s);
                        """,
                        (batch_id, str(dict(row)), error_reason),
                    )
                    continue

                serial = row["serial_number"].strip()
                seen_serials.add(serial)
                valid_rows += 1

                # Upsert: inserta si es nuevo, actualiza si ya existe (dispara Trigger UPDATE)
                cur.execute(
                    """
                    INSERT INTO it_assets (
                        serial_number, asset_type, brand, assigned_location, purchase_cost, status, batch_id
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (serial_number) DO UPDATE SET
                        asset_type = EXCLUDED.asset_type,
                        brand = EXCLUDED.brand,
                        assigned_location = EXCLUDED.assigned_location,
                        purchase_cost = EXCLUDED.purchase_cost,
                        status = EXCLUDED.status,
                        batch_id = EXCLUDED.batch_id;
                    """,
                    (
                        serial,
                        row["asset_type"].strip(),
                        row["brand"].strip(),
                        row["assigned_location"].strip(),
                        float(row["purchase_cost"]),
                        row["status"].strip().upper(),
                        batch_id,
                    ),
                )

        # 3. Cerrar lote como exitoso
        cur.execute(
            """
            UPDATE etl_batches
            SET total_rows = %s, valid_rows = %s, quarantined_rows = %s,
                status = 'SUCCESS', finished_at = CURRENT_TIMESTAMP
            WHERE batch_id = %s;
            """,
            (total_rows, valid_rows, quarantined_rows, batch_id),
        )
        conn.commit()
        logging.info(
            f"Batch {batch_id} SUCCESS | Total: {total_rows}, Valid: {valid_rows}, Quarantined: {quarantined_rows}"
        )

    except Exception as e:
        if conn:
            conn.rollback()
        logging.error(f"ETL Pipeline failed: {e}")
    finally:
        if conn:
            cur.close()
            conn.close()


if __name__ == "__main__":
    run_etl("data/raw_assets.csv")