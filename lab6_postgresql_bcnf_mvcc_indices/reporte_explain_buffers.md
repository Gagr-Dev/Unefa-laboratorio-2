# Reporte Técnico: Normalización BCNF, Auditoría Forense MVCC y Optimización con Índices (PostgreSQL 16)

## 1. Normalización hasta Forma Normal de Boyce-Codd (BCNF)

El diseño parte de una tabla legada desnormalizada de facturación (`facturacion_legada`) que mezclaba atributos de transacciones, abonados y planes tarifarios en una sola relación, generando anomalías de inserción, actualización y borrado por **dependencias transitivas**:

- `id_transaccion -> id_abonado -> {msisdn, nombre_completo, plan_codigo, saldo_centavos}`
- `plan_codigo -> {nombre_plan, tarifa_mensual_centavos, cuota_datos_mb, velocidad_max_mbps}`

En [01_schema_bcnf_y_outbox.sql](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab6_postgresql_bcnf_mvcc_indices/01_schema_bcnf_y_outbox.sql) se descompone el modelo dentro de una transacción DDL (`BEGIN ... COMMIT`) garantizando que todo determinante de una dependencia funcional no trivial sea superclave:

| Tabla | Clave Primaria / Candidata | Propósito en BCNF |
| :--- | :--- | :--- |
| `catalogo_planes_bcnf` | `plan_codigo` (PK) | Aísla los atributos propios del plan 5G. |
| `abonados_bcnf` | `id_abonado` (PK), `msisdn` (UNIQUE) | Mantiene el estado y saldo entero en centavos (`CHECK (saldo_centavos >= 0)`). |
| `transacciones_bss` | `id_transaccion` (PK) | Registra operaciones monetarias y telemetría semiestructurada en `metadata_jsonb JSONB NOT NULL`. |
| `outbox_events` | `id_evento` (PK), `idempotency_key` (UNIQUE) | Implementa el patrón *Transactional Outbox* para el Ejercicio 4. |

---

## 2. Inspección Forense MVCC (`ctid`, `xmin`, `xmax`)

PostgreSQL implementa Control de Concurrencia Multiversión (**MVCC**) sin sobrescribir las filas *in-place*. Al ejecutar un `UPDATE` sobre el abonado `+584140000001` (`id_abonado = b469323c-36f8-424a-b5ac-2d4493f4bcf1`) tras la carga de 50.000 filas en `postgres16` (ver [02_auditoria_mvcc_e_indices.sql](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab6_postgresql_bcnf_mvcc_indices/02_auditoria_mvcc_e_indices.sql) y [auditoria_mvcc_e_indices_salida.txt](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab6_postgresql_bcnf_mvcc_indices/auditoria_mvcc_e_indices_salida.txt)):

| Momento | `ctid` | `xmin` | `xmax` | `saldo_centavos` | Interpretación MVCC |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Antes del `UPDATE`** | `(0,1)` | `753` | `754` | `1001` | Tupla original insertada por `txid = 753` (bloqueo `FOR KEY SHARE` de la FK en `754`). |
| **Después del `UPDATE`** | `(844,22)` | `758` | `0` | `1501` | **Nueva tupla física** escrita en la página `844`, slot `22`, creada por `txid = 758` y vigente (`xmax = 0`). |

- **Implicación operativa**: los lectores concurrentes anteriores a `txid = 758` siguen leyendo la versión en `(0,1)` sin bloqueos de lectura, mientras que `AUTOVACUUM` / `VACUUM` reclamará posteriormente el espacio de la tupla muerta en `(0,1)`.

---

## 3. Comparativa `EXPLAIN (ANALYZE, BUFFERS)` — GIN vs. Seq Scan

Sobre 50.000 filas cargadas en `transacciones_bss` (1.250 páginas de *heap* de 8 kB), se evaluó la consulta de contención JSONB:

```sql
SELECT id_transaccion, id_abonado, monto_centavos, metadata_jsonb
FROM transacciones_bss
WHERE metadata_jsonb @> '{"antena_5g": "CCS-NORTE-01", "roaming": true}'::jsonb;
```

### Resultados reales en PostgreSQL 16

| Métrica | Antes del índice (`Seq Scan`) | Después de GIN `jsonb_path_ops` (`Bitmap Scan`) | Variación |
| :--- | :--- | :--- | :--- |
| **Operador principal** | `Seq Scan on transacciones_bss` | `Bitmap Heap Scan` + `Bitmap Index Scan` (`idx_tx_metadata_gin`) | Acceso indexado |
| **Costo estimado** | `0.00..1875.00` | `34.07..1371.60` (índice: `0.00..33.65`) | **-26.8%** |
| **Tiempo de ejecución** | `11.097 ms` | `2.678 ms` (`Bitmap Index Scan`: `1.076 ms`) | **-75.9% (4.14× más rápido)** |
| **Filas devueltas / descartadas** | `1666` devueltas / `48334` descartadas | `1666` exactas desde el índice | Sin filtrado en CPU |
| **Buffers (`shared hit`)** | `1250` (todo el *heap*) | `10` en índice + `1250` *heap blocks* | Localización en 10 páginas GIN |

> [!NOTE]
> Se utilizó `jsonb_path_ops` en lugar de `jsonb_ops` por defecto porque genera hashes compactos por ruta-valor para el operador `@>`, manteniendo el índice GIN en apenas **512 kB** para 50.000 documentos JSONB.

---

## 4. Evaluación del Índice BRIN sobre `created_at` y Comparativa de Tamaños

El índice **BRIN** (*Block Range Index*) únicamente almacena los valores `min`/`max` de `created_at` por rango de páginas físicas contiguas (`pages_per_range = 32`).

### Ejecución `EXPLAIN (ANALYZE, BUFFERS)` con BRIN (`created_at >= NOW() - INTERVAL '5 minutes'`)

- **Plan elegido**: `Bitmap Heap Scan on transacciones_bss` → `Bitmap Index Scan on idx_tx_created_brin`
- **Tiempo de ejecución**: **`0.221 ms`** (`Bitmap Index Scan`: `0.044 ms`)
- **Páginas leídas (`Buffers`)**: **`shared hit=39`** (`5` en el índice BRIN + `34` *lossy heap blocks*), frente a las `1250` páginas de un `Seq Scan` completo (**-96.9% de I/O de buffers**).
- **Filas**: `296` devueltas (`1064` descartadas en *Recheck* por granularidad de bloque).

### Tamaños de índices medidos (`pg_relation_size`)

| Índice | Tipo | Tabla | Tamaño en disco |
| :--- | :--- | :--- | :--- |
| `idx_tx_abonado_fecha` | B-Tree compuesto | `transacciones_bss` | `2464 kB` |
| `transacciones_bss_pkey` | B-Tree (UUID) | `transacciones_bss` | `2176 kB` |
| `abonados_bcnf_pkey` | B-Tree (UUID) | `abonados_bcnf` | `2072 kB` |
| `abonados_bcnf_msisdn_key` | B-Tree (UNIQUE) | `abonados_bcnf` | `1552 kB` |
| `idx_tx_metadata_gin` | GIN (`jsonb_path_ops`) | `transacciones_bss` | `512 kB` |
| `idx_abonados_plan` | B-Tree | `abonados_bcnf` | `336 kB` |
| `idx_tx_created_brin` | **BRIN** | `transacciones_bss` | **`24 kB`** |

`idx_tx_created_brin` ocupa apenas **24 kB** (~1% del tamaño de un B-Tree equivalente sobre 50.000 filas), ofreciendo un rendimiento sub-milisegundo (`0.221 ms`) en consultas temporales recientes sobre datos insertados cronológicamente.
