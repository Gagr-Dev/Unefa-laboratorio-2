-- Keyspace con NetworkTopologyStrategy RF=3 (quórum: R+W > N → 2+2 > 3)
CREATE KEYSPACE IF NOT EXISTS unefa_telco_5g
WITH replication = {
    'class': 'NetworkTopologyStrategy',
    'replication_factor': 3
}
AND durable_writes = true;

USE unefa_telco_5g;

-- Tabla CDR con Time-Bucketing diario (metodología Query-First)
-- Partition Key: (msisdn, bucket_fecha) → un bucket por abonado por día
-- Clustering: timestamp_evento DESC (reciente primero), id_cdr ASC (desempate)
CREATE TABLE IF NOT EXISTS cdr_por_abonado_dia (
    msisdn             TEXT,
    bucket_fecha       DATE,
    timestamp_evento   TIMESTAMP,
    id_cdr             UUID,
    tipo_evento        TEXT,
    duracion_segundos  INT,
    bytes_consumidos   BIGINT,
    costo_centavos     BIGINT,
    moneda             TEXT,
    celda_origen       TEXT,
    celda_destino      TEXT,
    tecnologia_red     TEXT,
    imsi               TEXT,
    plan_codigo        TEXT,

    PRIMARY KEY ((msisdn, bucket_fecha), timestamp_evento, id_cdr)
)
WITH CLUSTERING ORDER BY (timestamp_evento DESC, id_cdr ASC)
AND compaction = {
    'class': 'TimeWindowCompactionStrategy',
    'compaction_window_unit': 'DAYS',
    'compaction_window_size': 1
}
AND default_time_to_live = 7776000  -- TTL 90 días
AND compression = {
    'sstable_compression': 'LZ4Compressor',
    'chunk_length_in_kb': 64
}
AND gc_grace_seconds = 864000
AND caching = {
    'keys': 'ALL',
    'rows_per_partition': 'NONE'
}
AND comment = 'CDR por abonado y día con time-bucketing diario. Query-First para consulta por msisdn+fecha.';

DESCRIBE KEYSPACE unefa_telco_5g;
