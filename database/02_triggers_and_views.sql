-- Función del Trigger de Auditoría
CREATE OR REPLACE FUNCTION fn_audit_it_assets()
RETURNS TRIGGER AS $$
BEGIN
    IF (TG_OP = 'INSERT') THEN
        INSERT INTO audit_logs (table_name, record_identifier, operation, new_data)
        VALUES ('it_assets', NEW.serial_number, 'INSERT', to_jsonb(NEW));
        RETURN NEW;
    ELSIF (TG_OP = 'UPDATE') THEN
        NEW.updated_at = CURRENT_TIMESTAMP;
        INSERT INTO audit_logs (table_name, record_identifier, operation, old_data, new_data)
        VALUES ('it_assets', NEW.serial_number, 'UPDATE', to_jsonb(OLD), to_jsonb(NEW));
        RETURN NEW;
    ELSIF (TG_OP = 'DELETE') THEN
        INSERT INTO audit_logs (table_name, record_identifier, operation, old_data)
        VALUES ('it_assets', OLD.serial_number, 'DELETE', to_jsonb(OLD));
        RETURN OLD;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

-- Vincular el Trigger a la tabla it_assets
DROP TRIGGER IF EXISTS trg_audit_it_assets ON it_assets;
CREATE TRIGGER trg_audit_it_assets
AFTER INSERT OR UPDATE OR DELETE ON it_assets
FOR EACH ROW EXECUTE FUNCTION fn_audit_it_assets();

-- Vista 1: Resumen de calidad de datos por lote (Para soporte y monitoreo)
CREATE OR REPLACE VIEW vw_batch_quality_summary AS
SELECT 
    batch_id,
    file_name,
    status,
    total_rows,
    valid_rows,
    quarantined_rows,
    ROUND((valid_rows::NUMERIC / NULLIF(total_rows, 0)) * 100, 2) AS quality_percentage,
    started_at
FROM etl_batches
ORDER BY started_at DESC;

-- Vista 2: Inventario activo agrupado por sede y tipo
CREATE OR REPLACE VIEW vw_active_inventory_by_location AS
SELECT 
    assigned_location,
    asset_type,
    COUNT(*) AS total_units,
    SUM(purchase_cost) AS total_investment
FROM it_assets
WHERE status = 'ACTIVE'
GROUP BY assigned_location, asset_type;