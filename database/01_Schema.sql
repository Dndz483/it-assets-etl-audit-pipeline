-- 1. Control de ejecuciones del Pipeline (Trazabilidad)
CREATE TABLE IF NOT EXISTS etl_batches (
    batch_id SERIAL PRIMARY KEY,
    file_name VARCHAR(255) NOT NULL,
    file_sha256 VARCHAR(64) NOT NULL,
    total_rows INT DEFAULT 0,
    valid_rows INT DEFAULT 0,
    quarantined_rows INT DEFAULT 0,
    status VARCHAR(20) CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    started_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMP
);

-- 2. Tabla Principal de Producción (Datos limpios y validados)
CREATE TABLE IF NOT EXISTS it_assets (
    asset_id SERIAL PRIMARY KEY,
    serial_number VARCHAR(100) UNIQUE NOT NULL,
    asset_type VARCHAR(50) NOT NULL,
    brand VARCHAR(50) NOT NULL,
    assigned_location VARCHAR(100) NOT NULL,
    purchase_cost NUMERIC(12, 2) CHECK (purchase_cost >= 0),
    status VARCHAR(30) CHECK (status IN ('ACTIVE', 'MAINTENANCE', 'RETIRED')),
    batch_id INT REFERENCES etl_batches(batch_id),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 3. Tabla de Cuarentena (Datos sucios o rechazados para revisión)
CREATE TABLE IF NOT EXISTS quarantine_records (
    quarantine_id SERIAL PRIMARY KEY,
    batch_id INT REFERENCES etl_batches(batch_id),
    raw_payload TEXT NOT NULL,
    error_reason VARCHAR(255) NOT NULL,
    detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 4. Tabla de Auditoría (Historial automático de cambios)
CREATE TABLE IF NOT EXISTS audit_logs (
    audit_id SERIAL PRIMARY KEY,
    table_name VARCHAR(50) NOT NULL,
    record_identifier VARCHAR(100) NOT NULL,
    operation VARCHAR(10) CHECK (operation IN ('INSERT', 'UPDATE', 'DELETE')),
    old_data JSONB,
    new_data JSONB,
    changed_by VARCHAR(100) DEFAULT CURRENT_USER,
    changed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Índices para optimizar consultas de monitoreo y soporte
CREATE INDEX idx_assets_serial ON it_assets(serial_number);
CREATE INDEX idx_assets_status ON it_assets(status);
CREATE INDEX idx_quarantine_batch ON quarantine_records(batch_id);