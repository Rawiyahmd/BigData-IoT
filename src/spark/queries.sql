
-- =====================================================
-- MediPulse - Student 3
-- Spark SQL Queries on Medical Sensor Data
-- Source: Hudi Silver
-- Temporary View: medical_sensors
-- =====================================================


-- QUERY 1: Average vital signs by patient

SELECT
    patient_id,
    COUNT(*) AS total_measurements,
    ROUND(AVG(heart_rate), 2) AS avg_heart_rate,
    ROUND(AVG(pulse_rate), 2) AS avg_pulse_rate,
    ROUND(AVG(respiratory_rate), 2) AS avg_respiratory_rate,
    ROUND(AVG(spo2), 2) AS avg_spo2
FROM medical_sensors
GROUP BY patient_id
ORDER BY patient_id;


-- QUERY 2: Statistical analysis of vital signs

SELECT
    patient_id,

    MIN(heart_rate) AS min_heart_rate,
    MAX(heart_rate) AS max_heart_rate,
    ROUND(AVG(heart_rate), 2) AS avg_heart_rate,

    MIN(spo2) AS min_spo2,
    MAX(spo2) AS max_spo2,
    ROUND(AVG(spo2), 2) AS avg_spo2

FROM medical_sensors
GROUP BY patient_id
ORDER BY patient_id;


-- QUERY 3: Latest medical sensor measurements

SELECT
    record_id,
    patient_id,
    heart_rate,
    pulse_rate,
    respiratory_rate,
    spo2,
    event_time,
    source
FROM medical_sensors
ORDER BY event_time DESC
LIMIT 20;
