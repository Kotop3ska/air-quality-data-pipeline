-- Create databases
DROP DATABASE IF exists staging;
CREATE DATABASE IF NOT EXISTS staging;

DROP DATABASE IF exists storage;
CREATE DATABASE IF NOT EXISTS storage;

DROP DATABASE IF exists data_marts;
CREATE DATABASE IF NOT EXISTS data_marts;


-- Create queue with Kafka engine
DROP TABLE IF exists staging.air_quality_queue;
CREATE TABLE IF NOT EXISTS staging.air_quality_queue
(
    sensor_id Nullable(String),
    sensor_name Nullable(String),
    utm_x Nullable(String),
    utm_y Nullable(String),
    magnitude_id Nullable(String),
    magnitude_name Nullable(String),
    entry_date Nullable(String),
    value Nullable(String),
    is_interpolated Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'air_quality_stream',
    kafka_group_name = 'clickhouse_air_quality_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 10000,
    kafka_max_block_size = 10000;


-- Create raw table for raw data
DROP TABLE IF exists staging.air_quality_raw;
CREATE TABLE IF NOT EXISTS staging.air_quality_raw
(
    sensor_id Nullable(String),
    sensor_name Nullable(String),
    utm_x Nullable(String),
    utm_y Nullable(String),
    magnitude_id Nullable(String),
    magnitude_name Nullable(String),
    entry_date Nullable(String),
    value Nullable(String),
    is_interpolated Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),

    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow'),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;


-- Create mv to transfer data from queue to table with raw data
DROP TABLE IF exists staging.mv_air_quality_kafka;
CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_air_quality_kafka
TO staging.air_quality_raw
(
    sensor_id Nullable(String),
    sensor_name Nullable(String),
    utm_x Nullable(String),
    utm_y Nullable(String),
    magnitude_id Nullable(String),
    magnitude_name Nullable(String),
    entry_date Nullable(String),
    value Nullable(String),
    is_interpolated Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
AS
SELECT
    sensor_id,
    sensor_name,
    utm_x,
    utm_y,
    magnitude_id,
    magnitude_name,
    entry_date,
    value,
    is_interpolated,

    _timestamp_ms AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,

    _topic,
    _partition,
    _offset,
    _error,
    _raw_message

FROM staging.air_quality_queue;


-- Create table for error data
DROP TABLE IF exists staging.air_quality_errors;
CREATE TABLE IF NOT EXISTS staging.air_quality_errors
(
    sensor_id Nullable(String),
    sensor_name Nullable(String),
    utm_x Nullable(String),
    utm_y Nullable(String),
    magnitude_id Nullable(String),
    magnitude_name Nullable(String),
    entry_date Nullable(String),
    value Nullable(String),
    is_interpolated Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),

    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow'),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,

    _error Nullable(String),
    _raw_message Nullable(String),

    error_reason LowCardinality(String),

    INDEX idx_error_reason error_reason TYPE set(0) GRANULARITY 1,
    INDEX idx_raw_record_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, error_reason, _partition, _offset);


-- Create view for valid data
DROP VIEW IF exists staging.air_quality_valid_view;
CREATE OR REPLACE VIEW staging.air_quality_valid_view
(
    sensor_id UInt32,
    sensor_name Enum8(
        'Plaza de España' = 1,
        'Escuelas Aguirre' = 2,
        'Ramón y Cajal' = 3,
        'Arturo Soria' = 4,
        'Villaverde' = 5,
        'Farolillo' = 6,
        'Casa de Campo' = 7,
        'Barajas Pueblo' = 8,
        'Plaza del Carmen' = 9,
        'Moratalaz' = 10,
        'Cuatro Caminos' = 11,
        'Barrio del Pilar' = 12,
        'Vallecas' = 13,
        'Méndez Álvaro' = 14,
        'Castellana' = 15,
        'Parque del Retiro' = 16,
        'Plaza Castilla' = 17,
        'Ensanche de Vallecas' = 18,
        'Urb. Embajada' = 19,
        'Plaza Elíptica' = 20,
        'Sanchinarro' = 21,
        'El Pardo' = 22,
        'Juan Carlos I' = 23,
        'Tres Olivos' = 24
    ),
    utm_x Float64,
    utm_y Float64,
    magnitude_id UInt16,
    magnitude_name Enum8(
        '<PM2.5' = 5,
        '<PM10' = 6,
        'SO2' = 1,
        'CO' = 2,
        'NO' = 3,
        'NO2' = 4,
        'NOX' = 7,
        'O3' = 8,
        'TOLUENO' = 9,
        'BENCENO' = 10,
        'ETILBENCENO' = 11,
        'VV' = 12,
        'DV' = 13,
        'TEMP' = 14,
        'HR' = 15,
        'PRE' = 16,
        'RS' = 17,
        'PRECIPITACION' = 18,
        'SP_RBF_MULTIQUADRIQ' = 19,
        'SP_RBF_GAUSSIAN' = 20,
        'SP_RBF_LINEAR' = 21,
        'SP_IDW' = 22,
        'SP_KRIGING' = 23,
        'OC_RBF_MULTIQUADRIQ' = 24,
        'OC_RBF_GAUSSIAN' = 25,
        'OC_RBF_LINEAR' = 26,
        'OC_IDW' = 27,
        'OC_KRIGING' = 28
    ),
    entry_date DateTime,
    value Float64,
    is_interpolated UInt8,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,

    q0 AS
    (
        SELECT *
        FROM staging.air_quality_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )

SELECT
    toUInt32(q0.sensor_id) AS sensor_id,
    q0.sensor_name AS sensor_name,
    toFloat64(q0.utm_x) AS utm_x,
    toFloat64(q0.utm_y) AS utm_y,
    toUInt16(q0.magnitude_id) AS magnitude_id,
    q0.magnitude_name AS magnitude_name,
    toDateTime(q0.entry_date) AS entry_date,
    toFloat64(q0.value) AS value,
    toUInt8(q0.is_interpolated) AS is_interpolated,
    q0.record_inserted_at AS raw_record_inserted_at

FROM q0

WHERE NOT
(
    -- Validation of mandatory fields and Kafka
    notEmpty(ifNull(q0._error, ''))
    OR q0.sensor_id IS NULL
    OR q0.sensor_name IS NULL
    OR q0.utm_x IS NULL
    OR q0.utm_y IS NULL
    OR q0.magnitude_id IS NULL
    OR q0.magnitude_name IS NULL
    OR q0.entry_date IS NULL
    OR q0.value IS NULL
    OR q0.is_interpolated IS NULL

    -- Validation of sensor ID and name
    OR toUInt32OrNull(q0.sensor_id) IS NULL
    OR tuple(q0.sensor_id, q0.sensor_name) NOT IN
    (
        ('28079004', 'Plaza de España'),
        ('28079008', 'Escuelas Aguirre'),
        ('28079011', 'Ramón y Cajal'),
        ('28079016', 'Arturo Soria'),
        ('28079017', 'Villaverde'),
        ('28079018', 'Farolillo'),
        ('28079024', 'Casa de Campo'),
        ('28079027', 'Barajas Pueblo'),
        ('28079035', 'Plaza del Carmen'),
        ('28079036', 'Moratalaz'),
        ('28079038', 'Cuatro Caminos'),
        ('28079039', 'Barrio del Pilar'),
        ('28079040', 'Vallecas'),
        ('28079047', 'Méndez Álvaro'),
        ('28079048', 'Castellana'),
        ('28079049', 'Parque del Retiro'),
        ('28079050', 'Plaza Castilla'),
        ('28079054', 'Ensanche de Vallecas'),
        ('28079055', 'Urb. Embajada'),
        ('28079056', 'Plaza Elíptica'),
        ('28079057', 'Sanchinarro'),
        ('28079058', 'El Pardo'),
        ('28079059', 'Juan Carlos I'),
        ('28079060', 'Tres Olivos')
    )

    -- Validation of magnitude ID and name
    OR toUInt16OrNull(q0.magnitude_id) IS NULL
    OR tuple(q0.magnitude_id, q0.magnitude_name) NOT IN
    (
        ('1', 'SO2'),
        ('6', 'CO'),
        ('7', 'NO'),
        ('8', 'NO2'),
        ('9', '<PM2.5'),
        ('10', '<PM10'),
        ('12', 'NOX'),
        ('14', 'O3'),
        ('20', 'TOLUENO'),
        ('30', 'BENCENO'),
        ('35', 'ETILBENCENO'),
        ('81', 'VV'),
        ('82', 'DV'),
        ('83', 'TEMP'),
        ('86', 'HR'),
        ('87', 'PRE'),
        ('88', 'RS'),
        ('89', 'PRECIPITACION'),
        ('1010', 'SP_RBF_MULTIQUADRIQ'),
        ('1011', 'SP_RBF_GAUSSIAN'),
        ('1012', 'SP_RBF_LINEAR'),
        ('1013', 'SP_IDW'),
        ('1014', 'SP_KRIGING'),
        ('1020', 'OC_RBF_MULTIQUADRIQ'),
        ('1021', 'OC_RBF_GAUSSIAN'),
        ('1022', 'OC_RBF_LINEAR'),
        ('1023', 'OC_IDW'),
        ('1024', 'OC_KRIGING')
    )

    -- Validation of coordinates
    OR toFloat64OrNull(q0.utm_x) IS NULL
    OR toFloat64OrNull(q0.utm_y) IS NULL
    OR isFinite(toFloat64OrNull(q0.utm_x)) = 0
    OR isFinite(toFloat64OrNull(q0.utm_y)) = 0

    -- Validation of date
    OR toDateTimeOrNull(q0.entry_date) IS NULL

    -- Validation of measurement
    OR toFloat64OrNull(q0.value) IS NULL
    OR isFinite(toFloat64OrNull(q0.value)) = 0

    -- Validation of temperature
    OR
    (
        q0.magnitude_name = 'TEMP'
        AND
        (
            toFloat64OrNull(q0.value) < -50
            OR toFloat64OrNull(q0.value) > 50
        )
    )

    -- Validation of HR
    OR
    (
        q0.magnitude_name = 'HR'
        AND
        (
            toFloat64OrNull(q0.value) < 0
            OR toFloat64OrNull(q0.value) > 100
        )
    )

    -- Validation of interpolation flag
    OR toUInt8OrNull(q0.is_interpolated) IS NULL
    OR toUInt8OrNull(q0.is_interpolated) NOT IN (0, 1)
);

        
-- Create view for error data
DROP VIEW IF exists staging.air_quality_errors_view;
CREATE VIEW staging.air_quality_errors_view
(
    sensor_id Nullable(String),
    sensor_name Nullable(String),
    utm_x Nullable(String),
    utm_y Nullable(String),
    magnitude_id Nullable(String),
    magnitude_name Nullable(String),
    entry_date Nullable(String),
    value Nullable(String),
    is_interpolated Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),

    error_reason LowCardinality(String)
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,

    q0 AS
    (
        SELECT *
        FROM staging.air_quality_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )

SELECT
    sensor_id,
    sensor_name,
    utm_x,
    utm_y,
    magnitude_id,
    magnitude_name,
    entry_date,
    value,
    is_interpolated,

    q0._message_timestamp AS _message_timestamp,
	q0.record_inserted_at AS raw_record_inserted_at,
	now64(3, 'Europe/Moscow') AS record_inserted_at,

    _topic,
    _partition,
    _offset,
    _error,
    _raw_message,

    multiIf(
        -- validation of mandatory fields and Kafka
        notEmpty(ifNull(_error, '')), 'kafka_json_parse_error',
        sensor_id IS NULL, 'missing_sensor_id',
        sensor_name IS NULL, 'missing_sensor_name',
        utm_x IS NULL, 'missing_utm_x',
        utm_y IS NULL, 'missing_utm_y',
        magnitude_id IS NULL, 'missing_magnitude_id',
        magnitude_name IS NULL, 'missing_magnitude_name',
        entry_date IS NULL, 'missing_entry_date',
        value IS NULL, 'missing_value',
        is_interpolated IS NULL, 'missing_is_interpolated',

        -- validation of sensor ID and name
        toUInt32OrNull(sensor_id) IS NULL, 'invalid_sensor_id',
        tuple(sensor_id, sensor_name) NOT IN
        (
            ('28079004', 'Plaza de España'),
            ('28079008', 'Escuelas Aguirre'),
            ('28079011', 'Ramón y Cajal'),
            ('28079016', 'Arturo Soria'),
            ('28079017', 'Villaverde'),
            ('28079018', 'Farolillo'),
            ('28079024', 'Casa de Campo'),
            ('28079027', 'Barajas Pueblo'),
            ('28079035', 'Plaza del Carmen'),
            ('28079036', 'Moratalaz'),
            ('28079038', 'Cuatro Caminos'),
            ('28079039', 'Barrio del Pilar'),
            ('28079040', 'Vallecas'),
            ('28079047', 'Méndez Álvaro'),
            ('28079048', 'Castellana'),
            ('28079049', 'Parque del Retiro'),
            ('28079050', 'Plaza Castilla'),
            ('28079054', 'Ensanche de Vallecas'),
            ('28079055', 'Urb. Embajada'),
            ('28079056', 'Plaza Elíptica'),
            ('28079057', 'Sanchinarro'),
            ('28079058', 'El Pardo'),
            ('28079059', 'Juan Carlos I'),
            ('28079060', 'Tres Olivos')
        ), 'invalid_sensor_mapping',

        -- validation of magnitude ID and name
        toUInt16OrNull(magnitude_id) IS NULL, 'invalid_magnitude_id',

        tuple(magnitude_id, magnitude_name) NOT IN
        (
            ('1', 'SO2'),
            ('6', 'CO'),
            ('7', 'NO'),
            ('8', 'NO2'),
            ('9', '<PM2.5'),
            ('10', '<PM10'),
            ('12', 'NOX'),
            ('14', 'O3'),
            ('20', 'TOLUENO'),
            ('30', 'BENCENO'),
            ('35', 'ETILBENCENO'),
            ('81', 'VV'),
            ('82', 'DV'),
            ('83', 'TEMP'),
            ('86', 'HR'),
            ('87', 'PRE'),
            ('88', 'RS'),
            ('89', 'PRECIPITACION'),
            ('1010', 'SP_RBF_MULTIQUADRIQ'),
            ('1011', 'SP_RBF_GAUSSIAN'),
            ('1012', 'SP_RBF_LINEAR'),
            ('1013', 'SP_IDW'),
            ('1014', 'SP_KRIGING'),
            ('1020', 'OC_RBF_MULTIQUADRIQ'),
            ('1021', 'OC_RBF_GAUSSIAN'),
            ('1022', 'OC_RBF_LINEAR'),
            ('1023', 'OC_IDW'),
            ('1024', 'OC_KRIGING')
        ), 'invalid_magnitude_mapping',

        -- validation of coordinates
        toFloat64OrNull(utm_x) IS NULL, 'invalid_utm_x',
        ifNull(isFinite(toFloat64OrNull(utm_x)), 0) = 0, 'non_finite_utm_x',

        toFloat64OrNull(utm_y) IS NULL, 'invalid_utm_y',
        ifNull(isFinite(toFloat64OrNull(utm_y)), 0) = 0, 'non_finite_utm_y',

        -- validation of date
        toDateTimeOrNull(entry_date) IS NULL, 'invalid_entry_date',

        -- validation of measurement value
        toFloat64OrNull(value) IS NULL, 'invalid_value',
        ifNull(isFinite(toFloat64OrNull(value)), 0) = 0, 'non_finite_value',

        -- validation of temperature
        magnitude_name = 'TEMP'
            AND
            (
                toFloat64OrNull(value) < -50
                OR toFloat64OrNull(value) > 50
            ), 'temperature_out_of_range',

        -- validation of HR
        magnitude_name = 'HR'
            AND
            (
                toFloat64OrNull(value) < 0
                OR toFloat64OrNull(value) > 100
            ), 'humidity_out_of_range',

        -- validation of interpolation flag
        toUInt8OrNull(is_interpolated) IS NULL, 'invalid_is_interpolated',
        toUInt8OrNull(is_interpolated) NOT IN (0, 1), 'invalid_is_interpolated',

        'unknown_error'
    ) AS error_reason

FROM q0

WHERE
    notEmpty(ifNull(_error, ''))
    OR sensor_id IS NULL
    OR sensor_name IS NULL
    OR utm_x IS NULL
    OR utm_y IS NULL
    OR magnitude_id IS NULL
    OR magnitude_name IS NULL
    OR entry_date IS NULL
    OR value IS NULL
    OR is_interpolated IS NULL

    OR toUInt32OrNull(sensor_id) IS NULL
    OR tuple(sensor_id, sensor_name) NOT IN
    (
        ('28079004', 'Plaza de España'),
        ('28079008', 'Escuelas Aguirre'),
        ('28079011', 'Ramón y Cajal'),
        ('28079016', 'Arturo Soria'),
        ('28079017', 'Villaverde'),
        ('28079018', 'Farolillo'),
        ('28079024', 'Casa de Campo'),
        ('28079027', 'Barajas Pueblo'),
        ('28079035', 'Plaza del Carmen'),
        ('28079036', 'Moratalaz'),
        ('28079038', 'Cuatro Caminos'),
        ('28079039', 'Barrio del Pilar'),
        ('28079040', 'Vallecas'),
        ('28079047', 'Méndez Álvaro'),
        ('28079048', 'Castellana'),
        ('28079049', 'Parque del Retiro'),
        ('28079050', 'Plaza Castilla'),
        ('28079054', 'Ensanche de Vallecas'),
        ('28079055', 'Urb. Embajada'),
        ('28079056', 'Plaza Elíptica'),
        ('28079057', 'Sanchinarro'),
        ('28079058', 'El Pardo'),
        ('28079059', 'Juan Carlos I'),
        ('28079060', 'Tres Olivos')
    )

    OR toUInt16OrNull(magnitude_id) IS NULL
    OR tuple(magnitude_id, magnitude_name) NOT IN
    (
        ('1', 'SO2'),
        ('6', 'CO'),
        ('7', 'NO'),
        ('8', 'NO2'),
        ('9', '<PM2.5'),
        ('10', '<PM10'),
        ('12', 'NOX'),
        ('14', 'O3'),
        ('20', 'TOLUENO'),
        ('30', 'BENCENO'),
        ('35', 'ETILBENCENO'),
        ('81', 'VV'),
        ('82', 'DV'),
        ('83', 'TEMP'),
        ('86', 'HR'),
        ('87', 'PRE'),
        ('88', 'RS'),
        ('89', 'PRECIPITACION'),
        ('1010', 'SP_RBF_MULTIQUADRIQ'),
        ('1011', 'SP_RBF_GAUSSIAN'),
        ('1012', 'SP_RBF_LINEAR'),
        ('1013', 'SP_IDW'),
        ('1014', 'SP_KRIGING'),
        ('1020', 'OC_RBF_MULTIQUADRIQ'),
        ('1021', 'OC_RBF_GAUSSIAN'),
        ('1022', 'OC_RBF_LINEAR'),
        ('1023', 'OC_IDW'),
        ('1024', 'OC_KRIGING')
    )

    OR toFloat64OrNull(utm_x) IS NULL
    OR ifNull(isFinite(toFloat64OrNull(utm_x)), 0) = 0
    OR toFloat64OrNull(utm_y) IS NULL
    OR ifNull(isFinite(toFloat64OrNull(utm_y)), 0) = 0

    OR toDateTimeOrNull(entry_date) IS NULL

    OR toFloat64OrNull(value) IS NULL
    OR ifNull(isFinite(toFloat64OrNull(value)), 0) = 0

    OR
    (
        magnitude_name = 'TEMP'
        AND
        (
            toFloat64OrNull(value) < -50
            OR toFloat64OrNull(value) > 50
        )
    )

    OR
    (
        magnitude_name = 'HR'
        AND
        (
            toFloat64OrNull(value) < 0
            OR toFloat64OrNull(value) > 100
        )
    )

    OR toUInt8OrNull(is_interpolated) IS NULL
    OR toUInt8OrNull(is_interpolated) NOT IN (0, 1);
    
    
-- Create table for clean data
DROP TABLE IF exists storage.air_quality_clean;
CREATE TABLE IF NOT EXISTS storage.air_quality_clean
(
    sensor_id UInt32,

    sensor_name Enum8(
        'Plaza de España' = 1,
        'Escuelas Aguirre' = 2,
        'Ramón y Cajal' = 3,
        'Arturo Soria' = 4,
        'Villaverde' = 5,
        'Farolillo' = 6,
        'Casa de Campo' = 7,
        'Barajas Pueblo' = 8,
        'Plaza del Carmen' = 9,
        'Moratalaz' = 10,
        'Cuatro Caminos' = 11,
        'Barrio del Pilar' = 12,
        'Vallecas' = 13,
        'Méndez Álvaro' = 14,
        'Castellana' = 15,
        'Parque del Retiro' = 16,
        'Plaza Castilla' = 17,
        'Ensanche de Vallecas' = 18,
        'Urb. Embajada' = 19,
        'Plaza Elíptica' = 20,
        'Sanchinarro' = 21,
        'El Pardo' = 22,
        'Juan Carlos I' = 23,
        'Tres Olivos' = 24
    ),

    utm_x Float64,
    utm_y Float64,

    magnitude_id UInt16,

    magnitude_name Enum8(
        'SO2' = 1,
        'CO' = 2,
        'NO' = 3,
        'NO2' = 4,
        '<PM2.5' = 5,
        '<PM10' = 6,
        'NOX' = 7,
        'O3' = 8,
        'TOLUENO' = 9,
        'BENCENO' = 10,
        'ETILBENCENO' = 11,
        'VV' = 12,
        'DV' = 13,
        'TEMP' = 14,
        'HR' = 15,
        'PRE' = 16,
        'RS' = 17,
        'PRECIPITACION' = 18,
        'SP_RBF_MULTIQUADRIQ' = 19,
        'SP_RBF_GAUSSIAN' = 20,
        'SP_RBF_LINEAR' = 21,
        'SP_IDW' = 22,
        'SP_KRIGING' = 23,
        'OC_RBF_MULTIQUADRIQ' = 24,
        'OC_RBF_GAUSSIAN' = 25,
        'OC_RBF_LINEAR' = 26,
        'OC_IDW' = 27,
        'OC_KRIGING' = 28
    ),

    entry_date DateTime,
    value Float64,
    is_interpolated UInt8,

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3),

    INDEX idx_is_interpolated is_interpolated TYPE minmax GRANULARITY 1,
    INDEX idx_raw_record_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 1,

    PROJECTION projection_by_magnitude_value
    (
        SELECT *
        ORDER BY (magnitude_id, value, sensor_id, entry_date)
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(entry_date)
ORDER BY (sensor_id, magnitude_id, entry_date);


-- Create hourly statistics table
DROP TABLE IF exists data_marts.air_quality_stats_hourly;
CREATE TABLE IF NOT EXISTS data_marts.air_quality_stats_hourly
(
    event_hour DateTime,
    sensor_id UInt32,
    magnitude_id UInt16,

    measurements_count AggregateFunction(count),
    value_sum AggregateFunction(sum, Float64),
    value_avg AggregateFunction(avg, Float64),
    value_min AggregateFunction(min, Float64),
    value_max AggregateFunction(max, Float64),
    value_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_hour)
ORDER BY (sensor_id, magnitude_id, event_hour);


-- Create materialized view for hourly statistics
DROP TABLE IF exists data_marts.mv_stats_hourly;
CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_stats_hourly

TO data_marts.air_quality_stats_hourly

(
    event_hour DateTime,
    sensor_id UInt32,
    magnitude_id UInt16,

    measurements_count AggregateFunction(count),
    value_sum AggregateFunction(sum, Float64),
    value_avg AggregateFunction(avg, Float64),
    value_min AggregateFunction(min, Float64),
    value_max AggregateFunction(max, Float64),
    value_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)

AS

SELECT
    toStartOfHour(entry_date) AS event_hour,
    sensor_id,
    magnitude_id,

    countState() AS measurements_count,
    sumState(value) AS value_sum,
    avgState(value) AS value_avg,
    minState(value) AS value_min,
    maxState(value) AS value_max,
    quantileTDigestState(0.95)(value) AS value_p95

FROM storage.air_quality_clean

GROUP BY
    event_hour,
    sensor_id,
    magnitude_id;



