-- ============================================================================
-- EJERCICIO 2 - PASO 2.1: Normalización hasta BCNF y Transactional Outbox
-- Motor objetivo: PostgreSQL 16
-- Archivo: 01_schema_bcnf_y_outbox.sql
-- ============================================================================
--
-- ANÁLISIS DE LA TABLA LEGADA DESNORMALIZADA (facturacion_legada):
--   facturacion_legada(
--       id_transaccion, id_abonado, msisdn, nombre_abonado,
--       plan_codigo, nombre_plan, tarifa_mensual_centavos, cuota_datos_mb,
--       saldo_centavos, tipo_operacion, monto_centavos, metadata_jsonb, created_at
--   )
--
-- Dependencias funcionales detectadas que violan 2NF, 3NF y BCNF:
--   1. id_transaccion -> id_abonado, tipo_operacion, monto_centavos, metadata_jsonb, created_at
--   2. id_abonado     -> msisdn, nombre_abonado, plan_codigo, saldo_centavos (dependencia transitiva)
--   3. msisdn         -> id_abonado (clave candidata alternativa)
--   4. plan_codigo    -> nombre_plan, tarifa_mensual_centavos, cuota_datos_mb (dependencia transitiva)
--
-- Descomposición sin pérdida y preservación de dependencias en BCNF
-- (Todo determinante de cada dependencia funcional no trivial es superclave):
--   - catalogo_planes_bcnf (plan_codigo PK)
--   - abonados_bcnf        (id_abonado PK, msisdn UNIQUE, FK -> catalogo_planes_bcnf)
--   - transacciones_bss    (id_transaccion PK, FK -> abonados_bcnf, metadata_jsonb JSONB)
--   - outbox_events        (id_evento PK, idempotency_key UNIQUE) [Patrón Outbox para Lab 8]
-- ============================================================================

BEGIN;

-- Limpieza idempotente para re-ejecución controlada en laboratorio
DROP TABLE IF EXISTS outbox_events CASCADE;
DROP TABLE IF EXISTS transacciones_bss CASCADE;
DROP TABLE IF EXISTS abonados_bcnf CASCADE;
DROP TABLE IF EXISTS catalogo_planes_bcnf CASCADE;

-- ----------------------------------------------------------------------------
-- 1. Catálogo de Planes 5G (BCNF)
-- Determinante único: plan_codigo
-- ----------------------------------------------------------------------------
CREATE TABLE catalogo_planes_bcnf (
    plan_codigo             VARCHAR(32)  PRIMARY KEY,
    nombre_plan             VARCHAR(100) NOT NULL,
    tarifa_mensual_centavos BIGINT       NOT NULL CHECK (tarifa_mensual_centavos >= 0),
    cuota_datos_mb          INTEGER      NOT NULL CHECK (cuota_datos_mb > 0),
    velocidad_max_mbps      INTEGER      NOT NULL CHECK (velocidad_max_mbps > 0),
    activo                  BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at              TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE catalogo_planes_bcnf IS
    'Catálogo normalizado en BCNF de planes 5G; elimina la dependencia transitiva plan_codigo -> atributos del plan.';

-- ----------------------------------------------------------------------------
-- 2. Abonados BSS (BCNF)
-- Claves candidatas: id_abonado (PK), msisdn (UNIQUE)
-- ----------------------------------------------------------------------------
CREATE TABLE abonados_bcnf (
    id_abonado     UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    msisdn         VARCHAR(20)  NOT NULL UNIQUE,
    nombre_completo VARCHAR(150) NOT NULL,
    plan_codigo    VARCHAR(32)  NOT NULL REFERENCES catalogo_planes_bcnf(plan_codigo)
                                ON UPDATE CASCADE ON DELETE RESTRICT,
    saldo_centavos BIGINT       NOT NULL CHECK (saldo_centavos >= 0),
    moneda         CHAR(3)      NOT NULL DEFAULT 'USD',
    estado         VARCHAR(20)  NOT NULL DEFAULT 'ACTIVO'
                                CHECK (estado IN ('ACTIVO', 'SUSPENDIDO', 'CANCELADO')),
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Índice B-Tree sobre la clave foránea para acelerar joins y conteos por plan
CREATE INDEX idx_abonados_plan ON abonados_bcnf USING btree (plan_codigo);

COMMENT ON TABLE abonados_bcnf IS
    'Abonados en BCNF; saldo en centavos (entero) para evitar errores de punto flotante.';

-- ----------------------------------------------------------------------------
-- 3. Transacciones BSS (BCNF + Semi-estructurado JSONB)
-- Determinante único: id_transaccion
-- ----------------------------------------------------------------------------
CREATE TABLE transacciones_bss (
    id_transaccion UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    id_abonado     UUID        NOT NULL REFERENCES abonados_bcnf(id_abonado)
                               ON UPDATE CASCADE ON DELETE RESTRICT,
    tipo_operacion VARCHAR(30) NOT NULL
                               CHECK (tipo_operacion IN ('CARGO_DATOS', 'RECARGA', 'ROAMING_5G', 'RENOVACION_PLAN')),
    monto_centavos BIGINT      NOT NULL CHECK (monto_centavos > 0),
    moneda         CHAR(3)     NOT NULL DEFAULT 'USD',
    estado         VARCHAR(20) NOT NULL DEFAULT 'COMPLETADA'
                               CHECK (estado IN ('PENDIENTE', 'COMPLETADA', 'REVERTIDA', 'FALLIDA')),
    metadata_jsonb JSONB       NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Índice B-Tree compuesto para consultas de historial por abonado ordenado por fecha
CREATE INDEX idx_tx_abonado_fecha ON transacciones_bss USING btree (id_abonado, created_at DESC);

COMMENT ON TABLE transacciones_bss IS
    'Registro transaccional BSS en BCNF con columna semiestructurada metadata_jsonb para telemetría de red 5G.';

-- ----------------------------------------------------------------------------
-- 4. Transactional Outbox (Garantía de atomicidad DB + Event Streaming)
-- Utilizada en el Ejercicio 4 para publicación idempotente hacia ScyllaDB/CQRS
-- ----------------------------------------------------------------------------
CREATE TABLE outbox_events (
    id_evento       UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(50)  NOT NULL,
    aggregate_id    UUID         NOT NULL,
    event_type      VARCHAR(80)  NOT NULL,
    payload_jsonb   JSONB        NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    status          VARCHAR(20)  NOT NULL DEFAULT 'PENDING'
                                 CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    retry_count     INTEGER      NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

-- Índice B-Tree parcial: solo indexa eventos pendientes para polling de baja latencia
CREATE INDEX idx_outbox_pending
    ON outbox_events USING btree (created_at)
    WHERE status = 'PENDING';

COMMENT ON TABLE outbox_events IS
    'Tabla del patrón Transactional Outbox para garantizar consistencia eventual sin dual-write.';

COMMIT;
