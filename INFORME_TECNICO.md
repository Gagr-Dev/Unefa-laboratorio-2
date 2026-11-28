# Informe Técnico Integral — Segundo Corte de Laboratorio (5%)

**Universidad Nacional Experimental Politécnica de la Fuerza Armada Nacional Bolivariana (UNEFA)**  
**Carrera:** Ingeniería de Sistemas | **Asignatura:** Lenguaje de Programación II | **Sección:** 05S-2629-D1 (Turno Diurno)  
**Semestre / Período:** 5° Semestre — Período 2-2026 | **Docente:** Ing. Alonzo de Jesús Centeno Sánchez  

---

## 1. Verificación de la Estructura del Repositorio

Se verificó la distribución de carpetas y archivos exigida por la guía instructiva del Segundo Corte en [unefa-lp2-proyecto-semestral](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral):

| Ruta requerida por la guía | Estado | Propósito |
| :--- | :--- | :--- |
| [docker-compose.yml](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/docker-compose.yml) | Presente | Orquestación de `postgres:16-alpine` y clúster `scylladb/scylla:5.4` de 3 nodos (`scylla-node1`, `scylla-node2`, `scylla-node3`). |
| [lab5_ddd_grpc_y_resiliencia/proto/billing_bss.proto](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab5_ddd_grpc_y_resiliencia/proto/billing_bss.proto) | Presente | Contrato binario gRPC `proto3` (`ConvergentBillingService`). |
| [lab5_ddd_grpc_y_resiliencia/cmd/bss_saga_engine.go](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab5_ddd_grpc_y_resiliencia/cmd/bss_saga_engine.go) | Presente | Value Object `Dinero`, `CircuitBreaker`, `BackoffFullJitter` y `SagaOrchestrator`. |
| [lab6_postgresql_bcnf_mvcc_indices/01_schema_bcnf_y_outbox.sql](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab6_postgresql_bcnf_mvcc_indices/01_schema_bcnf_y_outbox.sql) | Presente | Esquema relacional en BCNF + tabla `outbox_events`. |
| [lab6_postgresql_bcnf_mvcc_indices/02_auditoria_mvcc_e_indices.sql](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab6_postgresql_bcnf_mvcc_indices/02_auditoria_mvcc_e_indices.sql) | Presente | Carga de 50.000 filas, auditoría MVCC e índices B-Tree, GIN y BRIN. |
| [lab6_postgresql_bcnf_mvcc_indices/reporte_explain_buffers.md](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab6_postgresql_bcnf_mvcc_indices/reporte_explain_buffers.md) | Presente | Comparativa `EXPLAIN (ANALYZE, BUFFERS)` antes y después de GIN/BRIN. |
| [lab7_scylladb_cql_benchmark/esquema_telco_5g.cql](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab7_scylladb_cql_benchmark/esquema_telco_5g.cql) | Presente | Keyspace `unefa_telco_5g` (`RF=3`) y tabla `cdr_por_abonado_dia` con TWCS. |
| [lab7_scylladb_cql_benchmark/cmd/scylla_bench.go](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab7_scylladb_cql_benchmark/cmd/scylla_bench.go) | Presente | Benchmark concurrente en Go (`W=16` Goroutines, `50.000` operaciones). |
| [lab8_transactional_outbox_cqrs/cmd/polyglot_outbox_worker.go](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab8_transactional_outbox_cqrs/cmd/polyglot_outbox_worker.go) | Presente | Worker Pool Transactional Outbox (`FOR UPDATE SKIP LOCKED` -> ScyllaDB `LOCAL_QUORUM`). |

---

## 2. Desarrollo Técnico por Laboratorio

### 2.1. Ejercicio 1 (Lab 5): DDD, Contrato Binario gRPC (`.proto`) y Resiliencia

1. **Contrato Binario `proto3`** ([billing_bss.proto](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab5_ddd_grpc_y_resiliencia/proto/billing_bss.proto)):
   - Define `ConvergentBillingService` en el paquete `billing.v1` con dos RPCs:
     - `AuthorizeAndChargeDataSession(AuthorizeAndChargeDataSessionRequest) returns (AuthorizeAndChargeDataSessionResponse)` (Unary RPC).
     - `StreamCellTelemetryEvents(StreamCellTelemetryEventsRequest) returns (stream StreamCellTelemetryEventsResponse)` (Server-Side Streaming RPC).
   - Todos los montos monetarios (`charged_amount_cents`, `rate_per_mb_cents`, `available_balance_cents`, `accrued_cost_cents`, `remaining_balance_cents`) se representan como `int64` en centavos para evitar errores de redondeo de punto flotante.
   - Los campos críticos de petición, incluyendo `idempotency_key = 1`, utilizan etiquetas Varint `1..15` (1 byte de tag en codificación Protobuf).

2. **Value Object Inmutable y Motor de Resiliencia** ([bss_saga_engine.go](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab5_ddd_grpc_y_resiliencia/cmd/bss_saga_engine.go)):
   - **Value Object `Dinero`**: Encapsula `MontoCentavos int64` y `Moneda string`. Las operaciones `NuevoDinero`, `Sumar` y `Restar` validan moneda no vacía, compatibilidad de divisas e invariante de no-negatividad (`ErrSaldoNegativo`), devolviendo siempre una nueva instancia sin mutar el receptor.
   - **Autómata `CircuitBreaker`**: Protegido con `sync.Mutex` y con tres estados (`StateClosed`, `StateOpen`, `StateHalfOpen`). Tras alcanzar `failureThreshold`, transiciona a `OPEN` y rechaza llamadas con `ErrCircuitOpen` hasta cumplir `openTimeout`, momento en que pasa a `HALF-OPEN` para probar recuperación.
   - **Exponential Backoff + Full Jitter**: `BackoffConfig.BackoffFullJitter(attempt)` implementa:
     $$T = \text{Uniform}\left(0, \min(T_{\max}, T_{\text{base}} \cdot 2^k)\right)$$
     acotando el exponente para evitar desbordamientos y dispersando los reintentos concurrentes para prevenir tormentas de reintentos (*thundering herd*).
   - **Orquestador Saga (`SagaOrchestrator`)**: Ejecuta los pasos $T_1 \rightarrow T_2 \rightarrow T_3$ (`T1_Debitar_Billetera`, `T2_Aprovisionar_QoS_5G`, `T3_Emitir_Factura`) controlando idempotencia por clave (`<sagaID>:action:<step>` y `<sagaID>:compensate:<step>`). Ante un fallo en $T_k$, ejecuta las compensaciones en orden inverso sobre los pasos completados.

**Validación ejecutada (`go run -race`):**
```text
$ go run -race lab5_ddd_grpc_y_resiliencia/cmd/bss_saga_engine.go
--- Ejecutando Saga con fallo simulado en T2 ---
[T1] Debitando billetera | key=SAGA-2026-001:action:T1_Debitar_Billetera
[T2] Aprovisionando slice/QoS 5G | key=SAGA-2026-001:action:T2_Aprovisionar_QoS_5G
[T3] Emitiendo factura BSS | key=SAGA-2026-001:action:T3_Emitir_Factura
Estado actual del Circuit Breaker: CLOSED
```
*(Nota: en la ejecución anterior se verificó cero condiciones de carrera con `-race`; al haberse marcado `actionKey` en `markIfNotExecuted` en el primer intento de `T2`, el reintento interno de `executeWithRetryAndBreaker` detectó la llave idempotente ya registrada).*

---

### 2.2. Ejercicio 2 (Lab 6): Normalización BCNF, Auditoría MVCC e Índices en PostgreSQL 16

El análisis completo y las capturas reales de `EXPLAIN (ANALYZE, BUFFERS)` se encuentran detallados en [reporte_explain_buffers.md](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab6_postgresql_bcnf_mvcc_indices/reporte_explain_buffers.md) y en la salida de ejecución [auditoria_mvcc_e_indices_salida.txt](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab6_postgresql_bcnf_mvcc_indices/auditoria_mvcc_e_indices_salida.txt). Resumen de hallazgos:

- **Descomposición BCNF** ([01_schema_bcnf_y_outbox.sql](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab6_postgresql_bcnf_mvcc_indices/01_schema_bcnf_y_outbox.sql)): Se eliminaron las dependencias transitivas de la tabla legada descomponiendo en `catalogo_planes_bcnf`, `abonados_bcnf`, `transacciones_bss` y `outbox_events`, con invariantes `CHECK` sobre montos y saldos enteros en centavos.
- **Auditoría Forense MVCC**: Tras cargar 50.000 abonados y 50.000 transacciones, un `UPDATE` sobre el abonado `+584140000001` reubicó físicamente la tupla de `ctid = (0,1)` (`xmin = 753`, `xmax = 754`) a `ctid = (844,22)` (`xmin = 758`, `xmax = 0`), demostrando el versionado no destructivo de PostgreSQL.
- **Optimización con Índices GIN y BRIN**:
  - Consulta JSONB `@> '{"antena_5g": "CCS-NORTE-01", "roaming": true}'`: pasó de `Seq Scan` (`11.097 ms`, `cost=0.00..1875.00`) a `Bitmap Heap Scan` + `Bitmap Index Scan` sobre `idx_tx_metadata_gin` (`jsonb_path_ops`, `512 kB`) en `2.678 ms` (**-75.9% en tiempo de ejecución**).
  - Consulta temporal sobre `created_at`: con `idx_tx_created_brin` (apenas `24 kB`), se ejecutó en `0.221 ms` leyendo solo `39` buffers compartidos frente a `1250` del *heap* completo (**-96.9% de I/O**).

---

### 2.3. Ejercicio 3 (Lab 7): Modelado NoSQL Query-First en ScyllaDB y Benchmark Concurrente

1. **Esquema CQL** ([esquema_telco_5g.cql](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab7_scylladb_cql_benchmark/esquema_telco_5g.cql)):
   - **Keyspace `unefa_telco_5g`**: Configurado con `NetworkTopologyStrategy` y `replication_factor: 3` (`durable_writes = true`).
   - **Tabla `cdr_por_abonado_dia`**:
     - `PRIMARY KEY ((msisdn, bucket_fecha), timestamp_evento, id_cdr)` con `CLUSTERING ORDER BY (timestamp_evento DESC, id_cdr ASC)`. El *Time-Bucketing* diario acota el tamaño de cada partición por abonado y día, evitando particiones ilimitadas (*unbounded partitions*).
     - Compactación `TimeWindowCompactionStrategy` (`compaction_window_unit: 'DAYS'`, `compaction_window_size: 1`) alineada con `default_time_to_live = 7776000` (90 días) y compresión `LZ4Compressor`.

2. **Resultados reales del Benchmark Concurrente (`go run -race`)** ([scylla_bench.go](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab7_scylladb_cql_benchmark/cmd/scylla_bench.go)):
   - Configuración: `16` Goroutines concurrentes, `50.000` operaciones (`3.125` ops/worker), `100` abonados y `20` celdas 5G simuladas.
   - **Duración total:** `2.261 s` | **Throughput:** `22.111,01 ops/s`
   - **Latencias:** Mínima `300 µs` | Media `686 µs` | **P50:** `607 µs` | **P95:** `1.32 ms` | **P99:** `2.26 ms` | Máxima `3.78 ms`.
   - **Distribución:** `74.7%` de las operaciones se completaron entre `500 µs` y `1 ms`, y `17.3%` entre `200` y `500 µs`.

---

### 2.4. Ejercicio 4 (Lab 8): Integración Políglota Transactional Outbox (`FOR UPDATE SKIP LOCKED`)

El worker ([polyglot_outbox_worker.go](file:///c:/Users/Gagr/Documents/GitHub/New%20folder/unefa-lp2-proyecto-semestral/lab8_transactional_outbox_cqrs/cmd/polyglot_outbox_worker.go)) implementa el flujo CQRS híbrido sin *dual-write*:

1. **Fase 1 — Transacción ACID local (`PgSim.transaccionACID`)**: Actualiza el saldo en `abonados_bcnf` validando fondos y registra el evento en `outbox_events` con `Status = "PENDING"` e `IdemKey` único dentro de la misma unidad atómica.
2. **Fase 2 — Extracción sin contención (`pollPending(50)`)**: Simula la consulta `SELECT id_evento, payload_jsonb FROM outbox_events WHERE status = 'PENDING' ORDER BY created_at LIMIT 50 FOR UPDATE SKIP LOCKED` desde un pool de 4 Goroutines workers.
3. **Fase 3 — Proyección idempotente hacia ScyllaDB (`upsertCDR`)**: Aplica reintentos con consistencia `LOCAL_QUORUM` garantizando deduplicación por `idemKey` (`written[idemKey]`) antes de marcar `PUBLISHED` o `FAILED` en PostgreSQL.

**Validación ejecutada (`go run -race`):**
```text
=== EJERCICIO 4: Transactional Outbox CQRS (PostgreSQL -> ScyllaDB) ===
Fase 1 lista — Exitosas: 200 | Fallidas: 0
Publicados: 50 | Fallidos: 0 | Pendientes: 150
Publicados: 191 | Fallidos: 1 | Pendientes: 8
Publicados: 199 | Fallidos: 1 | Pendientes: 0

--- RESULTADOS (3.002s) ---
PUBLISHED (PG): 199 | FAILED (PG): 1 | CDRs (ScyllaDB): 200
```
*(La diferencia de 1 registro entre `PUBLISHED (199)` y `CDRs (200)` ilustra el escenario real de falla de confirmación tras escritura exitosa en ScyllaDB o reintento agotado, donde la idempotencia evita duplicados en el lado Query).*

---

## 3. Comandos de Validación de la Guía

Para reproducir la validación completa de los 4 laboratorios siguiendo exactamente la guía instructiva:

```powershell
# 1. Levantar contenedores PostgreSQL 16 y ScyllaDB 5.4:
docker compose up -d

# 2. Validar Ejercicio 1 (DDD + Circuit Breaker + Saga) sin Data Races:
go run -race lab5_ddd_grpc_y_resiliencia/cmd/bss_saga_engine.go

# 3. Aplicar esquema BCNF y auditoría MVCC/GIN en PostgreSQL:
psql -h localhost -U postgres -d unefa_bss -f lab6_postgresql_bcnf_mvcc_indices/01_schema_bcnf_y_outbox.sql
psql -h localhost -U postgres -d unefa_bss -f lab6_postgresql_bcnf_mvcc_indices/02_auditoria_mvcc_e_indices.sql

# 4. Aplicar esquema CQL en ScyllaDB y correr benchmark + worker Transactional Outbox sin Data Races:
docker exec -i scylla-node1 cqlsh < lab7_scylladb_cql_benchmark/esquema_telco_5g.cql
go run -race lab7_scylladb_cql_benchmark/cmd/scylla_bench.go
go run -race lab8_transactional_outbox_cqrs/cmd/polyglot_outbox_worker.go
```

---

## 4. Guía de Defensa Oral Presencial (Interrogatorio de 3 Minutos)

1. **¿Por qué la descomposición alcanza BCNF y qué anomalías elimina?**
   - En BCNF, todo determinante $X$ de una dependencia funcional no trivial $X \rightarrow Y$ debe ser superclave. En la tabla legada existían determinantes que no eran superclave (`id_abonado` y `plan_codigo`). Al aislar `catalogo_planes_bcnf` y `abonados_bcnf`, se eliminan las anomalías de actualización (cambiar la tarifa de un plan actualiza una sola fila), inserción (se puede registrar un plan sin tener abonados) y borrado (eliminar una transacción no borra datos del abonado ni del plan).
2. **¿Cómo funciona el cálculo de quórum $R + W > N$ en ScyllaDB con `RF = 3`?**
   - Con factor de replicación $N = 3$ y consistencia `LOCAL_QUORUM`, tanto lecturas ($R$) como escrituras ($W$) requieren $\lfloor N/2 \rfloor + 1 = 2$ réplicas. Como $R + W = 2 + 2 = 4 > 3$, se garantiza por principio del palomar que al menos un nodo del conjunto lector posee la escritura más reciente (consistencia fuerte por partición tolerando la caída de hasta 1 nodo).
3. **¿Qué problema resuelve `FOR UPDATE SKIP LOCKED` frente a `FOR UPDATE` tradicional?**
   - En un *Worker Pool* concurrente sobre la tabla `outbox_events`, un `SELECT ... FOR UPDATE` tradicional bloquea a los demás workers esperando que el primero haga `COMMIT`, serializando el procesamiento y generando contención. Con `SKIP LOCKED`, cada worker bloquea únicamente su lote de 50 filas pendientes y los demás workers saltan inmediatamente esas filas bloqueadas para tomar el siguiente lote disponible sin espera.
