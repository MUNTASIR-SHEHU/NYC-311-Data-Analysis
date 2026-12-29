-- ============================================================================
-- NYC 311 Service Requests: ingestion, cleaning, validation and analysis
-- Database: SQLite (accessed through Python sqlite3)
-- Source: Kaggle archive for NYC 311 Service Requests; archived 46-column CSV
--
-- IMPORTANT:
-- 1. Confirm the extracted CSV header matches the mapping in Section 2.
-- 2. The Kaggle data dictionary specifies Created Date / Closed Date as
--    MM/DD/YY HH:MM:SS AM/PM. Parsing is delegated to parse_nyc_timestamp(),
--    registered by the companion notebook. The notebook tests two-digit years
--    and AM/PM handling before import. Unknown formats become NULL and are
--    flagged; inspect examples and parse-failure rates before interpreting.
-- 3. Borough values are checked against the five NYC boroughs plus the known
--    'UNSPECIFIED' sentinel, which is retained but separately counted. The
--    status dictionary lists Assigned, Cancelled, Closed, and Pending followed
--    by + (not exhaustive); the Kaggle profile reports six distinct labels.
--    Strict status checks remain disabled until all observed labels are
--    inspected from the actual CSV.
--
-- The raw table is append-only. This file never updates or deletes raw rows.
-- CSV ingestion is performed by the notebook with the standard-library csv
-- module and a transactionally checkpointed batch loader.
--
-- SQL Section 3 uses three SQLite scalar functions registered by the notebook:
--   parse_nyc_timestamp(TEXT) -> ISO timestamp TEXT or NULL
--   safe_float(TEXT)           -> finite REAL or NULL
--   is_unexpected_status(TEXT) -> INTEGER 0/1 (0 until the status list is set)
-- Run the SQL transformations from the notebook connection (or register the
-- same functions on another SQLite connection) rather than the bare sqlite3
-- command-line shell.
-- ============================================================================

-- 1. TABLES AND ANALYTICAL VIEW

CREATE TABLE IF NOT EXISTS raw_service_requests (
    ingest_row_id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_file TEXT NOT NULL,
    ingest_timestamp TEXT NOT NULL,
    unique_key TEXT,
    created_date TEXT,
    closed_date TEXT,
    agency TEXT,
    agency_name TEXT,
    complaint_type TEXT,
    descriptor TEXT,
    location_type TEXT,
    incident_zip TEXT,
    incident_address TEXT,
    street_name TEXT,
    cross_street_1 TEXT,
    cross_street_2 TEXT,
    intersection_street_1 TEXT,
    intersection_street_2 TEXT,
    address_type TEXT,
    city TEXT,
    landmark TEXT,
    facility_type TEXT,
    status TEXT,
    due_date TEXT,
    resolution_description TEXT,
    resolution_action_updated_date TEXT,
    community_board TEXT,
    bbl TEXT,
    borough TEXT,
    x_coordinate_state_plane TEXT,
    y_coordinate_state_plane TEXT,
    open_data_channel_type TEXT,
    park_facility_name TEXT,
    park_borough TEXT,
    vehicle_type TEXT,
    taxi_company_borough TEXT,
    taxi_pick_up_location TEXT,
    bridge_highway_name TEXT,
    bridge_highway_direction TEXT,
    road_ramp TEXT,
    bridge_highway_segment TEXT,
    latitude TEXT,
    longitude TEXT,
    location TEXT,
    zip_codes TEXT,
    community_districts TEXT,
    borough_boundaries TEXT,
    city_council_districts TEXT,
    police_precincts TEXT
);

-- The column names and order exactly match the checkpoint code in the notebook.
CREATE TABLE IF NOT EXISTS ingestion_state (
    source_file TEXT PRIMARY KEY,
    file_size_bytes INTEGER NOT NULL,
    file_mtime_ns INTEGER NOT NULL,
    committed_rows INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('in_progress', 'completed')),
    started_at TEXT NOT NULL,
    completed_at TEXT,
    last_updated TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cleaned_service_requests (
    ingest_row_id INTEGER PRIMARY KEY,
    unique_key TEXT,
    created_ts TEXT,
    closed_ts TEXT,
    resolution_days REAL,
    resolution_hours REAL,
    is_closed INTEGER NOT NULL,
    has_closed_date_value INTEGER NOT NULL,
    agency TEXT,
    complaint_type TEXT,
    descriptor TEXT,
    incident_zip TEXT,
    borough TEXT,
    status TEXT,
    latitude REAL,
    longitude REAL,
    flag_duplicate_source_key INTEGER NOT NULL,
    flag_missing_created_timestamp INTEGER NOT NULL,
    flag_missing_closed_timestamp INTEGER NOT NULL,
    flag_invalid_created_timestamp INTEGER NOT NULL,
    flag_invalid_closed_timestamp INTEGER NOT NULL,
    flag_negative_resolution INTEGER NOT NULL,
    flag_missing_coordinates INTEGER NOT NULL,
    flag_nonnumeric_coordinates INTEGER NOT NULL,
    flag_out_of_range_coordinates INTEGER NOT NULL,
    flag_invalid_zip INTEGER NOT NULL,
    flag_unexpected_borough INTEGER NOT NULL,
    flag_unexpected_status INTEGER NOT NULL
);

-- SQLite has no CREATE OR REPLACE VIEW. This only replaces the derived view;
-- raw and cleaned tables are preserved.
DROP VIEW IF EXISTS v_service_requests_clean;
CREATE VIEW v_service_requests_clean AS
SELECT * FROM cleaned_service_requests;

-- 2. CSV INGESTION REFERENCE (PYTHON)
--
-- Ingestion is performed by the notebook with csv.DictReader / csv.reader:
-- - Exact source header checked against the 46-field mapping below.
-- - Source values are inserted as TEXT using parameterised placeholders.
-- - Inserts are batched; row inserts and checkpoint updates share a transaction.
-- - A rerun resumes from ingestion_state.committed_rows.
-- - File size and nanosecond modification time must match the checkpoint.
-- - Import is marked completed only after the full CSV is read successfully.
--
-- CSV header -> raw column mapping:
--   Unique Key -> unique_key                         Created Date -> created_date
--   Closed Date -> closed_date                       Agency -> agency
--   Agency Name -> agency_name                       Complaint Type -> complaint_type
--   Descriptor -> descriptor                         Location Type -> location_type
--   Incident Zip -> incident_zip                     Incident Address -> incident_address
--   Street Name -> street_name                       Cross Street 1 -> cross_street_1
--   Cross Street 2 -> cross_street_2                 Intersection Street 1 -> intersection_street_1
--   Intersection Street 2 -> intersection_street_2   Address Type -> address_type
--   City -> city                                     Landmark -> landmark
--   Facility Type -> facility_type                   Status -> status
--   Due Date -> due_date                             Resolution Description -> resolution_description
--   Resolution Action Updated Date -> resolution_action_updated_date
--   Community Board -> community_board               BBL -> bbl
--   Borough -> borough                               X Coordinate (State Plane) -> x_coordinate_state_plane
--   Y Coordinate (State Plane) -> y_coordinate_state_plane
--   Open Data Channel Type -> open_data_channel_type
--   Park Facility Name -> park_facility_name         Park Borough -> park_borough
--   Vehicle Type -> vehicle_type                     Taxi Company Borough -> taxi_company_borough
--   Taxi Pick Up Location -> taxi_pick_up_location   Bridge Highway Name -> bridge_highway_name
--   Bridge Highway Direction -> bridge_highway_direction
--   Road Ramp -> road_ramp                           Bridge Highway Segment -> bridge_highway_segment
--   Latitude -> latitude                             Longitude -> longitude
--   Location -> location                             Zip Codes -> zip_codes
--   Community Districts -> community_districts       Borough Boundaries -> borough_boundaries
--   City Council Districts -> city_council_districts Police Precincts -> police_precincts
--
-- Source column count is 46. The notebook contains the exact ordered lists
-- used for ingestion; it rejects header/order mismatches instead of guessing.

-- 3. CLEANING AND FEATURE ENGINEERING
--
-- This set-based statement is the full-table SQL equivalent of the notebook's
-- batched cleaning function. It is idempotent by ingest_row_id. For a large
-- archive, the notebook uses batches so progress can be resumed safely.
-- parse_nyc_timestamp and safe_float must be registered on the SQLite
-- connection before this statement is executed.

INSERT OR IGNORE INTO cleaned_service_requests (
    ingest_row_id, unique_key, created_ts, closed_ts,
    resolution_days, resolution_hours, is_closed, has_closed_date_value,
    agency, complaint_type, descriptor, incident_zip, borough, status,
    latitude, longitude, flag_duplicate_source_key,
    flag_missing_created_timestamp, flag_missing_closed_timestamp,
    flag_invalid_created_timestamp, flag_invalid_closed_timestamp,
    flag_negative_resolution, flag_missing_coordinates,
    flag_nonnumeric_coordinates, flag_out_of_range_coordinates,
    flag_invalid_zip, flag_unexpected_borough, flag_unexpected_status
)
WITH parsed AS MATERIALIZED (
    SELECT
        r.*,
        NULLIF(TRIM(r.unique_key), '') AS normalized_unique_key,
        parse_nyc_timestamp(r.created_date) AS created_ts,
        parse_nyc_timestamp(r.closed_date) AS closed_ts,
        safe_float(r.latitude) AS parsed_latitude,
        safe_float(r.longitude) AS parsed_longitude
    FROM raw_service_requests AS r
),
prepared AS MATERIALIZED (
    SELECT
        p.*,
        CASE WHEN p.created_ts IS NOT NULL AND p.closed_ts IS NOT NULL
             THEN julianday(p.closed_ts) - julianday(p.created_ts)
             ELSE NULL END AS resolution_days,
        COUNT(*) OVER (PARTITION BY p.normalized_unique_key) AS unique_key_count
    FROM parsed AS p
)
SELECT
    q.ingest_row_id,
    q.normalized_unique_key,
    q.created_ts,
    q.closed_ts,
    q.resolution_days,
    CASE WHEN q.resolution_days IS NOT NULL THEN q.resolution_days * 24.0 ELSE NULL END,
    CASE WHEN q.closed_ts IS NOT NULL THEN 1 ELSE 0 END,
    CASE WHEN NULLIF(TRIM(q.closed_date), '') IS NOT NULL THEN 1 ELSE 0 END,
    NULLIF(TRIM(q.agency), ''),
    NULLIF(TRIM(q.complaint_type), ''),
    NULLIF(TRIM(q.descriptor), ''),
    NULLIF(TRIM(q.incident_zip), ''),
    NULLIF(TRIM(q.borough), ''),
    NULLIF(TRIM(q.status), ''),
    q.parsed_latitude,
    q.parsed_longitude,
    CASE WHEN q.normalized_unique_key IS NOT NULL AND q.unique_key_count > 1
         THEN 1 ELSE 0 END,
    CASE WHEN NULLIF(TRIM(q.created_date), '') IS NULL THEN 1 ELSE 0 END,
    CASE WHEN NULLIF(TRIM(q.closed_date), '') IS NULL THEN 1 ELSE 0 END,
    CASE WHEN NULLIF(TRIM(q.created_date), '') IS NOT NULL AND q.created_ts IS NULL
         THEN 1 ELSE 0 END,
    CASE WHEN NULLIF(TRIM(q.closed_date), '') IS NOT NULL AND q.closed_ts IS NULL
         THEN 1 ELSE 0 END,
    CASE WHEN q.resolution_days < 0 THEN 1 ELSE 0 END,
    CASE WHEN NULLIF(TRIM(q.latitude), '') IS NULL
           OR NULLIF(TRIM(q.longitude), '') IS NULL THEN 1 ELSE 0 END,
    CASE WHEN (NULLIF(TRIM(q.latitude), '') IS NOT NULL AND q.parsed_latitude IS NULL)
           OR (NULLIF(TRIM(q.longitude), '') IS NOT NULL AND q.parsed_longitude IS NULL)
         THEN 1 ELSE 0 END,
    CASE WHEN (q.parsed_latitude IS NOT NULL AND q.parsed_latitude NOT BETWEEN -90 AND 90)
           OR (q.parsed_longitude IS NOT NULL AND q.parsed_longitude NOT BETWEEN -180 AND 180)
         THEN 1 ELSE 0 END,
    CASE WHEN NULLIF(TRIM(q.incident_zip), '') IS NOT NULL
           AND TRIM(q.incident_zip) NOT GLOB '[0-9][0-9][0-9][0-9][0-9]'
         THEN 1 ELSE 0 END,
    CASE WHEN NULLIF(TRIM(q.borough), '') IS NOT NULL
           AND UPPER(TRIM(q.borough)) NOT IN
               ('BRONX', 'BROOKLYN', 'MANHATTAN', 'QUEENS', 'STATEN ISLAND', 'UNSPECIFIED')
         THEN 1 ELSE 0 END,
    is_unexpected_status(q.status)
FROM prepared AS q;

-- 4. VALIDATION REPORT
-- Counts are informational. Missing closure dates / coordinates can be
-- legitimate; parsing failures, negative durations and invalid coordinates
-- should be inspected rather than silently dropped.

SELECT 'raw_rows' AS check_name, COUNT(*) AS row_count
FROM raw_service_requests
UNION ALL
SELECT 'cleaned_rows', COUNT(*) FROM cleaned_service_requests
UNION ALL
SELECT 'missing_unique_keys', COUNT(*)
FROM raw_service_requests WHERE unique_key IS NULL OR TRIM(unique_key) = ''
UNION ALL
SELECT 'rows_with_duplicate_unique_keys', COUNT(*)
FROM cleaned_service_requests WHERE flag_duplicate_source_key = 1
UNION ALL
SELECT 'missing_created_timestamps', COUNT(*)
FROM cleaned_service_requests WHERE flag_missing_created_timestamp = 1
UNION ALL
SELECT 'invalid_created_timestamps', COUNT(*)
FROM cleaned_service_requests WHERE flag_invalid_created_timestamp = 1
UNION ALL
SELECT 'missing_closed_timestamps_legitimate_open', COUNT(*)
FROM cleaned_service_requests WHERE flag_missing_closed_timestamp = 1
UNION ALL
SELECT 'invalid_closed_timestamps', COUNT(*)
FROM cleaned_service_requests WHERE flag_invalid_closed_timestamp = 1
UNION ALL
SELECT 'negative_resolution_durations', COUNT(*)
FROM cleaned_service_requests WHERE flag_negative_resolution = 1
UNION ALL
SELECT 'missing_coordinate_values', COUNT(*)
FROM cleaned_service_requests WHERE flag_missing_coordinates = 1
UNION ALL
SELECT 'nonnumeric_coordinates', COUNT(*)
FROM cleaned_service_requests WHERE flag_nonnumeric_coordinates = 1
UNION ALL
SELECT 'out_of_range_coordinates', COUNT(*)
FROM cleaned_service_requests WHERE flag_out_of_range_coordinates = 1
UNION ALL
SELECT 'invalid_zip_codes', COUNT(*)
FROM cleaned_service_requests WHERE flag_invalid_zip = 1
UNION ALL
SELECT 'unexpected_borough_values', COUNT(*)
FROM cleaned_service_requests WHERE flag_unexpected_borough = 1
UNION ALL
SELECT 'unassigned_borough_values', COUNT(*)
FROM cleaned_service_requests WHERE UPPER(TRIM(COALESCE(borough, ''))) = 'UNSPECIFIED'
UNION ALL
SELECT 'unexpected_status_values_if_configured', COUNT(*)
FROM cleaned_service_requests WHERE flag_unexpected_status = 1
UNION ALL
SELECT 'missing_borough_values', COUNT(*)
FROM cleaned_service_requests WHERE borough IS NULL
UNION ALL
SELECT 'missing_complaint_type_values', COUNT(*)
FROM cleaned_service_requests WHERE complaint_type IS NULL
UNION ALL
SELECT 'missing_agency_values', COUNT(*)
FROM cleaned_service_requests WHERE agency IS NULL;

-- 5. PROFILING AND ANALYTICAL DATASETS

-- Complaint counts by type.
SELECT complaint_type, COUNT(*) AS n_requests
FROM v_service_requests_clean
GROUP BY complaint_type
ORDER BY n_requests DESC;

-- Complaint counts by borough.
SELECT borough, COUNT(*) AS n_requests
FROM v_service_requests_clean
GROUP BY borough
ORDER BY n_requests DESC;

-- Monthly complaint volume (all cleaned records with valid creation timestamps).
SELECT strftime('%Y-%m', created_ts) AS created_year_month,
       COUNT(*) AS n_requests
FROM v_service_requests_clean
WHERE created_ts IS NOT NULL
GROUP BY strftime('%Y-%m', created_ts)
ORDER BY created_year_month;

-- Agency and status profile.
SELECT agency, status, COUNT(*) AS n_requests
FROM v_service_requests_clean
GROUP BY agency, status
ORDER BY n_requests DESC;

-- RQ1: valid, non-negative response-time summary by complaint type.
SELECT
    complaint_type,
    COUNT(*) AS n_requests,
    COUNT(created_ts) AS n_valid_created_timestamps,
    SUM(has_closed_date_value) AS n_source_closed_date_present,
    COUNT(closed_ts) AS n_parsed_closed_dates,
    SUM(CASE WHEN is_closed = 1 AND resolution_days >= 0 THEN 1 ELSE 0 END)
        AS n_valid_resolution_durations,
    ROUND(AVG(CASE WHEN is_closed = 1 AND resolution_days >= 0
                   THEN resolution_days END), 3) AS mean_resolution_days,
    MIN(CASE WHEN is_closed = 1 AND resolution_days >= 0
             THEN resolution_days END) AS min_resolution_days,
    MAX(CASE WHEN is_closed = 1 AND resolution_days >= 0
             THEN resolution_days END) AS max_resolution_days
FROM v_service_requests_clean
GROUP BY complaint_type
ORDER BY n_requests DESC;

-- RQ2: counts for the complaint-type × borough chi-square test.
SELECT COALESCE(NULLIF(TRIM(complaint_type), ''), 'Unknown') AS complaint_type,
       COALESCE(NULLIF(UPPER(TRIM(borough)), ''), 'UNKNOWN') AS borough,
       COUNT(*) AS n_requests
FROM v_service_requests_clean
GROUP BY COALESCE(NULLIF(TRIM(complaint_type), ''), 'Unknown'),
         COALESCE(NULLIF(UPPER(TRIM(borough)), ''), 'UNKNOWN')
ORDER BY n_requests DESC;

-- Supplementary association: ZIP-month volume and mean valid resolution duration.
SELECT
    incident_zip,
    strftime('%Y-%m', created_ts) AS created_year_month,
    COUNT(*) AS total_requests_created,
    SUM(has_closed_date_value) AS n_source_closed_date_present,
    COUNT(closed_ts) AS n_parsed_closed_dates,
    SUM(CASE WHEN is_closed = 1 AND resolution_days >= 0 THEN 1 ELSE 0 END)
        AS n_valid_nonnegative_durations,
    CAST(SUM(has_closed_date_value) AS REAL) / COUNT(*) AS source_closure_proportion,
    CAST(COUNT(closed_ts) AS REAL) / COUNT(*) AS parsed_closure_proportion,
    ROUND(AVG(CASE WHEN is_closed = 1 AND resolution_days >= 0
                   THEN resolution_days END), 3) AS avg_resolution_days_among_closed
FROM v_service_requests_clean
WHERE incident_zip IS NOT NULL
  AND created_ts IS NOT NULL
  AND flag_invalid_zip = 0
GROUP BY incident_zip, strftime('%Y-%m', created_ts)
HAVING COUNT(*) >= 10
ORDER BY incident_zip, created_year_month;

-- Request-level regression data. Weekday is Monday=0 through Sunday=6,
-- matching pandas datetime.dt.dayofweek in the notebook.
SELECT
    ingest_row_id,
    unique_key,
    resolution_days AS outcome_resolution_days,
    complaint_type,
    borough,
    agency,
    incident_zip,
    CAST(strftime('%H', created_ts) AS INTEGER) AS created_hour,
    ((CAST(strftime('%w', created_ts) AS INTEGER) + 6) % 7) AS created_day_of_week,
    CAST(strftime('%m', created_ts) AS INTEGER) AS created_month,
    CAST(strftime('%Y', created_ts) AS INTEGER) AS created_year,
    latitude,
    longitude,
    LENGTH(descriptor) AS descriptor_length,
    flag_duplicate_source_key,
    flag_invalid_zip,
    flag_unexpected_borough,
    flag_missing_coordinates
FROM v_service_requests_clean
WHERE is_closed = 1 AND resolution_days >= 0 AND created_ts IS NOT NULL;

-- END OF FILE
