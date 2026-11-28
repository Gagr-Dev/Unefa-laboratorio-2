-- ============================================================================
-- EJERCICIO 2 - PASO 2.2: Auditoría Forense MVCC e Índices (GIN / BRIN / B-Tree)
-- Motor objetivo: PostgreSQL 16
-- Archivo: 02_auditoria_mvcc_e_indices.sql
-- ============================================================================

\pset pager off

-- ----------------------------------------------------------------------------
-- 1. Carga masiva de prueba (5 planes + 50.000 abonados + 50.000 transacciones)
-- ----------------------------------------------------------------------------
INSERT INTO catalogo_planes_bcnf (plan_codigo, nombre_plan, tarifa_mensual_centavos, cuota_datos_mb, velocidad_max_mbps)
VALUES
    ('PLAN_5G_BASICO',   '5G Esencial 20GB',     1500,  20480,  300),
    ('PLAN_5G_PLUS',     '5G Plus 50GB',         2500,  51200,  600),
    ('PLAN_5G_PRO',      '5G Pro 100GB',         4000, 102400, 1000),
    ('PLAN_5G_ULTRA',    '5G Ultra Ilimitado',   6500, 512000, 1500),
    ('PLAN_5G_EMPRESA',  '5G Corporativo SLA',   9900, 999999, 2000)
ON CONFLICT (plan_codigo) DO NOTHING;

-- Insertar 50.000 abonados con MSISDN determinístico
INSERT INTO abonados_bcnf (msisdn, nombre_completo, plan_codigo, saldo_centavos, moneda, estado)
SELECT
    '+58414' || LPAD(gs::TEXT, 7, '0'),
    'Abonado Prueba ' || gs,
    (ARRAY['PLAN_5G_BASICO', 'PLAN_5G_PLUS', 'PLAN_5G_PRO', 'PLAN_5G_ULTRA', 'PLAN_5G_EMPRESA'])[1 + (gs % 5)],
    1000 + (gs % 5000),
    'USD',
    'ACTIVO'
FROM generate_series(1, 50000) AS gs;

-- Insertar 50.000 transacciones en orden cronológico (correlación física para BRIN)
WITH abonados_enumerados AS (
    SELECT id_abonado, ROW_NUMBER() OVER (ORDER BY msisdn) AS rn
    FROM abonados_bcnf
)
INSERT INTO transacciones_bss (id_abonado, tipo_operacion, monto_centavos, moneda, estado, metadata_jsonb, created_at)
SELECT
    ae.id_abonado,
    (ARRAY['CARGO_DATOS', 'ROAMING_5G', 'RECARGA', 'RENOVACION_PLAN'])[1 + (gs % 4)],
    100 + (gs % 2500),
    'USD',
    'COMPLETADA',
    jsonb_build_object(
        'antena_5g', (ARRAY['CCS-NORTE-01', 'CCS-ESTE-02', 'VAL-SUR-03', 'MCB-CENTRO-01', 'BQTO-OESTE-02'])[1 + (gs % 5)],
        'roaming',   (gs % 6 = 0),
        'banda',     (ARRAY['n78', 'n257', 'n41'])[1 + (gs % 3)],
        'latencia_ms', 8 + (gs % 25)
    ),
    NOW() - ((50000 - gs) * INTERVAL '1 second')
FROM generate_series(1, 50000) AS gs
JOIN abonados_enumerados ae ON ae.rn = 1 + ((gs - 1) % 50000);

ANALYZE catalogo_planes_bcnf;
ANALYZE abonados_bcnf;
ANALYZE transacciones_bss;

\echo '══════════════════════════════════════════════════════════════════'
\echo '  CARGA COMPLETADA: 50.000 abonados + 50.000 transacciones'
\echo '══════════════════════════════════════════════════════════════════'

-- ----------------------------------------------------------------------------
-- 2. Inspección Forense MVCC (ctid, xmin, xmax)
-- ----------------------------------------------------------------------------
\echo ''
\echo '──── MVCC ANTES del UPDATE ────'
SELECT ctid, xmin, xmax, id_abonado, msisdn, saldo_centavos
FROM abonados_bcnf
WHERE msisdn = '+584140000001';

UPDATE abonados_bcnf
SET saldo_centavos = saldo_centavos + 500,
    updated_at     = NOW()
WHERE msisdn = '+584140000001';

\echo ''
\echo '──── MVCC DESPUÉS del UPDATE ────'
SELECT ctid, xmin, xmax, id_abonado, msisdn, saldo_centavos
FROM abonados_bcnf
WHERE msisdn = '+584140000001';

\echo ''
\echo '  OBSERVACIÓN: Nótese que ctid cambió (nueva ubicación física en el heap),'
\echo '  xmin tomó el txid de la transacción del UPDATE, y xmax = 0 indica'
\echo '  que esta nueva versión de la tupla está vigente.'

-- ----------------------------------------------------------------------------
-- 3. EXPLAIN (ANALYZE, BUFFERS) ANTES de crear el índice GIN (Seq Scan)
-- ----------------------------------------------------------------------------
\echo ''
\echo '══════════════════════════════════════════════════════════════════'
\echo '  EXPLAIN ANALYZE *ANTES* de crear índice GIN (Seq Scan esperado)'
\echo '══════════════════════════════════════════════════════════════════'

EXPLAIN (ANALYZE, BUFFERS)
SELECT id_transaccion, id_abonado, monto_centavos, metadata_jsonb
FROM transacciones_bss
WHERE metadata_jsonb @> '{"antena_5g": "CCS-NORTE-01", "roaming": true}'::jsonb;

-- ----------------------------------------------------------------------------
-- 4. Creación de índices GIN (jsonb_path_ops) y BRIN (created_at)
-- ----------------------------------------------------------------------------
CREATE INDEX idx_tx_metadata_gin
    ON transacciones_bss USING GIN (metadata_jsonb jsonb_path_ops);
\echo '  ✓ Índice GIN (jsonb_path_ops) creado sobre transacciones_bss.metadata_jsonb'

CREATE INDEX idx_tx_created_brin
    ON transacciones_bss USING BRIN (created_at) WITH (pages_per_range = 32);
\echo '  ✓ Índice BRIN creado sobre transacciones_bss.created_at'
\echo '  ✓ Índices B-Tree existentes ya cubren msisdn (UNIQUE), plan_codigo y (id_abonado, created_at)'

ANALYZE transacciones_bss;

-- ----------------------------------------------------------------------------
-- 5. EXPLAIN (ANALYZE, BUFFERS) DESPUÉS del índice GIN (Bitmap Index Scan)
-- ----------------------------------------------------------------------------
\echo ''
\echo '══════════════════════════════════════════════════════════════════'
\echo '  EXPLAIN ANALYZE *DESPUÉS* de crear índice GIN (Bitmap Scan esperado)'
\echo '══════════════════════════════════════════════════════════════════'

EXPLAIN (ANALYZE, BUFFERS)
SELECT id_transaccion, id_abonado, monto_centavos, metadata_jsonb
FROM transacciones_bss
WHERE metadata_jsonb @> '{"antena_5g": "CCS-NORTE-01", "roaming": true}'::jsonb;

-- ----------------------------------------------------------------------------
-- 6. EXPLAIN (ANALYZE, BUFFERS) con índice BRIN sobre rango temporal reciente
-- ----------------------------------------------------------------------------
\echo ''
\echo '══════════════════════════════════════════════════════════════════'
\echo '  EXPLAIN ANALYZE con índice BRIN sobre created_at'
\echo '══════════════════════════════════════════════════════════════════'

EXPLAIN (ANALYZE, BUFFERS)
SELECT id_transaccion, id_abonado, monto_centavos, created_at
FROM transacciones_bss
WHERE created_at >= NOW() - INTERVAL '5 minutes';

-- ----------------------------------------------------------------------------
-- 7. Estadísticas finales de filas y tamaño de índices
-- ----------------------------------------------------------------------------
\echo ''
\echo '══════════════════════════════════════════════════════════════════'
\echo '  ESTADÍSTICAS FINALES'
\echo '══════════════════════════════════════════════════════════════════'

SELECT 'outbox_events' AS tabla, COUNT(*) AS filas FROM outbox_events
UNION ALL
SELECT 'catalogo_planes_bcnf', COUNT(*) FROM catalogo_planes_bcnf
UNION ALL
SELECT 'abonados_bcnf', COUNT(*) FROM abonados_bcnf
UNION ALL
SELECT 'transacciones_bss', COUNT(*) FROM transacciones_bss
ORDER BY filas, tabla;

SELECT
    indexrelname AS indice,
    pg_size_pretty(pg_relation_size(indexrelid)) AS tamaño
FROM pg_stat_user_indexes
ORDER BY pg_relation_size(indexrelid) DESC, indexrelname;

\echo ''
\echo '══════════════════════════════════════════════════════════════════'
\echo '  FIN DE 02_auditoria_mvcc_e_indices.sql'
\echo '══════════════════════════════════════════════════════════════════'
