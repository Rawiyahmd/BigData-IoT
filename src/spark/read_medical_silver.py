
from pyspark.sql import SparkSession

# 1. Create Spark session
spark = (
    SparkSession.builder
    .appName("MediPulse-Silver-Reader")
    .getOrCreate()
)

# 2. Local Hudi table path
silver_path = "file:///opt/project/medical_sensor_silver"

# 3. Read Hudi table
df = (
    spark.read
    .format("hudi")
    .load(silver_path)
)

# 4. Display schema and data
print("=== MEDIPULSE SILVER SCHEMA ===")
df.printSchema()

print("=== FIRST 10 RECORDS ===")
df.show(10, truncate=False)

print("=== TOTAL RECORDS ===")
print(df.count())

spark.stop()
