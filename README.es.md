🌐 [Read in English](README.md)

# Pipeline ETL y Auditoría de Activos IT

Pipeline automatizado de insercion, validación de calidad de datos y auditoría en base de datos desarrollado con **Python** y **PostgreSQL**. Diseñado para simular flujos reales de gestión de activos tecnológicos donde los archivos CSV entrantes contienen registros corruptos, duplicados o fuera de política que deben aislarse sin comprometer la integridad de producción.

---

## Arquitectura y Flujo de Trabajo

```text
[Datos Crudos CSV] 
      │
      ▼  (Verificación SHA-256 y Registro de Lote)
[Motor ETL Python] ──► Filas Inválidas ──► [quarantine_records]
      │
      ▼  (Transacción ACID Upsert)
[it_assets (Producción)] ──► Trigger PL/pgSQL ──► [audit_logs (JSONB)]
```

### Estructura del Proyecto

```text
it-assets-etl-audit-pipeline/
├── data/
│   └── raw_assets.csv             # Dataset de prueba con registros válidos y corruptos
├── database/
│   ├── 01_schema.sql              # Esquema relacional, restricciones e índices
│   └── 02_triggers_and_views.sql  # Triggers de auditoría JSONB y vistas de monitoreo
├── src/
│   ├── etl_pipeline.py            # Script transaccional de extracción, validación y carga
│   └── health_check.py            # Herramienta de diagnóstico operativo y control de SLA
├── logs/                          # Logs de ejecución y monitoreo (ignorados en Git)
├── .env.example                   # Plantilla de variables de entorno
├── .gitignore
├── requirements.txt
├── README.md
└── README.es.md
```

---

## Características Técnicas Principales

* **Patrón de Cuarentena de Datos:** Los registros inválidos (seriales vacíos, costos negativos, estados no permitidos o duplicados dentro del mismo lote) se desvían a `quarantine_records` con el motivo exacto del error, permitiendo que los datos válidos continúen hacia producción.
* **Integridad y Trazabilidad de Archivos:** Cada ingesta calcula el hash `SHA-256` del archivo origen y registra métricas del lote (`total_rows`, `valid_rows`, `quarantined_rows`) en `etl_batches`.
* **Auditoría Automatizada en Base de Datos:** Un trigger en PostgreSQL (`AFTER INSERT OR UPDATE OR DELETE`) captura los cambios a nivel de fila (`OLD` vs. `NEW`) en formato `JSONB` dentro de `audit_logs`.
* **Transacciones ACID e Idempotencia:** Utiliza `ON CONFLICT (serial_number) DO UPDATE` dentro de transacciones atómicas (`COMMIT` / `ROLLBACK`) para evitar cargas parciales ante fallos.
* **Monitoreo Operativo (Health Check):** Incluye `health_check.py` para verificar la latencia de conexión, el espacio en disco por tabla (`pg_total_relation_size`) y el cumplimiento del umbral mínimo de calidad de datos (SLA).

---

## Instalación y Ejecución

### 1. Inicialización de la Base de Datos (PostgreSQL)
Crea una base de datos llamada `it_assets_db` y ejecuta los scripts SQL en orden:
```bash
psql -U postgres -d it_assets_db -f database/01_schema.sql
psql -U postgres -d it_assets_db -f database/02_triggers_and_views.sql
```

### 2. Configuración del Entorno Python
```bash
python -m venv venv
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
# Linux/macOS:
# source venv/bin/activate

pip install -r requirements.txt
```

### 3. Configurar Variables de Entorno
Copia `.env.example` a `.env` y completa tus credenciales de PostgreSQL:
```env
DB_HOST=localhost
DB_PORT=Puerto_db
DB_NAME=it_assets_db
DB_USER=postgres
DB_PASSWORD=tu_contraseña
```

### 4. Ejecutar el Pipeline y el Diagnóstico
```bash
python src/etl_pipeline.py
python src/health_check.py
```

---

## Consultas de Monitoreo

```sql
-- Consultar porcentajes de calidad por lote procesado
SELECT * FROM vw_batch_quality_summary;

-- Inspeccionar registros rechazados y causas raíz
SELECT batch_id, error_reason, raw_payload FROM quarantine_records;

-- Revisar historial de auditoría JSONB para actualizaciones de activos
SELECT record_identifier, operation, old_data, new_data, changed_at FROM audit_logs;
```
