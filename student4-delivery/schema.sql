--
-- PostgreSQL database dump
--

\restrict nud5usHxmJhobqZTDHICYgWpYAtLn9MnUpnEpcph3UmKdhZIMLtVdUP5RJBfD61

-- Dumped from database version 16.16 (Debian 16.16-1.pgdg13+1)
-- Dumped by pg_dump version 16.16 (Debian 16.16-1.pgdg13+1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: public; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA public;


--
-- Name: SCHEMA public; Type: COMMENT; Schema: -; Owner: -
--

COMMENT ON SCHEMA public IS 'standard public schema';


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: medical_alerts; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.medical_alerts (
    record_id text NOT NULL,
    patient_id text NOT NULL,
    heart_rate double precision,
    pulse_rate double precision,
    respiratory_rate double precision,
    spo2 double precision,
    time_seconds double precision,
    event_time timestamp with time zone,
    source text,
    alert_type text NOT NULL,
    alert_timestamp timestamp with time zone NOT NULL,
    alert_context text
);


--
-- Name: medical_ecg_confusion_matrix; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.medical_ecg_confusion_matrix (
    actual_label text NOT NULL,
    predicted_label text NOT NULL,
    count bigint
);


--
-- Name: medical_ecg_evaluation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.medical_ecg_evaluation (
    model_name text NOT NULL,
    accuracy double precision,
    "precision" double precision,
    recall double precision,
    f1_score double precision,
    test_count bigint,
    normal_precision double precision,
    normal_recall double precision,
    normal_f1 double precision,
    abnormal_precision double precision,
    abnormal_recall double precision,
    abnormal_f1 double precision
);


--
-- Name: medical_ecg_predictions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.medical_ecg_predictions (
    record_key text NOT NULL,
    record_id integer,
    subject_group text,
    sample_index integer,
    lead text,
    beat_symbol text,
    label double precision,
    prediction double precision,
    probability jsonb
);


--
-- Name: medical_ml_cluster_stats; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.medical_ml_cluster_stats (
    cluster integer NOT NULL,
    record_count bigint,
    avg_heart_rate double precision,
    avg_pulse_rate double precision,
    avg_respiratory_rate double precision,
    avg_spo2 double precision,
    avg_anomaly_score double precision,
    outlier_count bigint
);


--
-- Name: medical_ml_evaluation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.medical_ml_evaluation (
    model text NOT NULL,
    k integer NOT NULL,
    total_records bigint NOT NULL,
    silhouette_score double precision,
    distance_threshold double precision,
    outlier_count bigint,
    analysis_context text,
    evaluation_timestamp timestamp with time zone NOT NULL
);


--
-- Name: medical_sensors; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.medical_sensors (
    record_id text NOT NULL,
    patient_id text NOT NULL,
    heart_rate double precision,
    pulse_rate double precision,
    respiratory_rate double precision,
    spo2 double precision,
    time_seconds double precision,
    event_time timestamp with time zone,
    source text
);


--
-- Name: medical_streaming_metrics; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.medical_streaming_metrics (
    window_start timestamp with time zone NOT NULL,
    window_end timestamp with time zone NOT NULL,
    patient_id text NOT NULL,
    total_measurements bigint,
    avg_heart_rate double precision,
    avg_pulse_rate double precision,
    avg_respiratory_rate double precision,
    avg_spo2 double precision
);


--
-- Name: ml_predictions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.ml_predictions (
    record_id text NOT NULL,
    patient_id text NOT NULL,
    cluster integer NOT NULL,
    CONSTRAINT ml_predictions_cluster_check CHECK ((cluster = ANY (ARRAY[0, 1, 2])))
);


--
-- Name: remote_ml_predictions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.remote_ml_predictions (
    record_id text NOT NULL,
    patient_id text NOT NULL,
    heart_rate double precision,
    pulse_rate double precision,
    respiratory_rate double precision,
    spo2 double precision,
    cluster integer NOT NULL,
    anomaly_score double precision,
    is_statistical_outlier boolean,
    analysis_context text
);


--
-- Name: medical_alerts medical_alerts_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.medical_alerts
    ADD CONSTRAINT medical_alerts_pkey PRIMARY KEY (record_id, alert_type);


--
-- Name: medical_ecg_confusion_matrix medical_ecg_confusion_matrix_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.medical_ecg_confusion_matrix
    ADD CONSTRAINT medical_ecg_confusion_matrix_pkey PRIMARY KEY (actual_label, predicted_label);


--
-- Name: medical_ecg_evaluation medical_ecg_evaluation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.medical_ecg_evaluation
    ADD CONSTRAINT medical_ecg_evaluation_pkey PRIMARY KEY (model_name);


--
-- Name: medical_ecg_predictions medical_ecg_predictions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.medical_ecg_predictions
    ADD CONSTRAINT medical_ecg_predictions_pkey PRIMARY KEY (record_key);


--
-- Name: medical_ml_cluster_stats medical_ml_cluster_stats_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.medical_ml_cluster_stats
    ADD CONSTRAINT medical_ml_cluster_stats_pkey PRIMARY KEY (cluster);


--
-- Name: medical_ml_evaluation medical_ml_evaluation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.medical_ml_evaluation
    ADD CONSTRAINT medical_ml_evaluation_pkey PRIMARY KEY (model, k);


--
-- Name: medical_sensors medical_sensors_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.medical_sensors
    ADD CONSTRAINT medical_sensors_pkey PRIMARY KEY (record_id);


--
-- Name: medical_streaming_metrics medical_streaming_metrics_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.medical_streaming_metrics
    ADD CONSTRAINT medical_streaming_metrics_pkey PRIMARY KEY (patient_id, window_start, window_end);


--
-- Name: ml_predictions ml_predictions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.ml_predictions
    ADD CONSTRAINT ml_predictions_pkey PRIMARY KEY (record_id);


--
-- Name: remote_ml_predictions remote_ml_predictions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.remote_ml_predictions
    ADD CONSTRAINT remote_ml_predictions_pkey PRIMARY KEY (record_id);


--
-- Name: ml_predictions ml_predictions_record_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.ml_predictions
    ADD CONSTRAINT ml_predictions_record_id_fkey FOREIGN KEY (record_id) REFERENCES public.medical_sensors(record_id);


--
-- PostgreSQL database dump complete
--

\unrestrict nud5usHxmJhobqZTDHICYgWpYAtLn9MnUpnEpcph3UmKdhZIMLtVdUP5RJBfD61

