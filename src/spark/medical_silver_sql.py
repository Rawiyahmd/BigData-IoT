
from pyspark.sql import SparkSession

# 1. Create Spark Session
spark = (
    SparkSession.builder
    .appName("MediPulse-Spark-SQL")
    .getOrCreate()
)

# 2. Read Hudi Silver Table
silver_path = "file:///opt/project/medical_sensor_silver"

df = (
    spark.read
    .format("hudi")
    .load(silver_path)
)

# 3. Create SQL Temporary View
df.createOrReplaceTempView("medical_sensors")

print("\n=== QUERY 1: ALL MEDICAL RECORDS ===")

spark.sql("""
    SELECT *
    FROM medical_sensors
    LIMIT 10
""").show(truncate=False)

print("\n=== QUERY 2: AVERAGE MEDICAL MEASUREMENTS ===")

spark.sql("""
    SELECT
        patient_id,
        ROUND(AVG(heart_rate), 2) AS avg_heart_rate,
        ROUND(AVG(pulse_rate), 2) AS avg_pulse_rate,
        ROUND(AVG(respiratory_rate), 2) AS avg_respiratory_rate,
        ROUND(AVG(spo2), 2) AS avg_spo2
    FROM medical_sensors
    GROUP BY patient_id
""").show(truncate=False)

print("\n=== QUERY 3: RECORDS COUNT BY PATIENT ===")

spark.sql("""
    SELECT
        patient_id,
        COUNT(*) AS total_records
    FROM medical_sensors
    GROUP BY patient_id
""").show()

print("\n=== QUERY 4: MIN AND MAX HEART RATE ===")

spark.sql("""
    SELECT
        MIN(heart_rate) AS min_heart_rate,
        MAX(heart_rate) AS max_heart_rate,
        MIN(spo2) AS min_spo2,
        MAX(spo2) AS max_spo2
    FROM medical_sensors
""").show()

# 4. Stop Spark
spark.stop()
