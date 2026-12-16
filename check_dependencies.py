from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("MediPulseDependencyCheck").getOrCreate()

print("=== LOADED HUDI/KAFKA JARS ===")
jars = spark.sparkContext._jsc.sc().listJars().toList()

for i in range(jars.size()):
    jar = str(jars.apply(i))
    if "hudi" in jar.lower() or "kafka" in jar.lower():
        print(jar)

print("=== TEST COMPLETE ===")
spark.stop()
