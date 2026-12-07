from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from medical_alerts import configure_s3

spark = (
    SparkSession.builder
    .appName("MediPulse-ML-Evaluation")
    .config("spark.serializer",
            "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    configure_s3(spark)

    features = [
        "heart_rate",
        "pulse_rate",
        "respiratory_rate",
        "spo2"
    ]

    df = spark.read.format("hudi").load(
        "s3a://silver/medical_sensor_silver"
    )

    df = df.select("record_id", "patient_id", *features)

    for feature in features:
        df = df.withColumn(
            feature, F.col(feature).cast("double")
        )

    df = df.dropna(
        subset=["record_id", "patient_id"] + features
    )

    total_records = df.count()

    print("Total ML records:", total_records)

    assembler = VectorAssembler(
        inputCols=features,
        outputCol="raw_features"
    )

    assembled = assembler.transform(df)

    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withMean=True,
        withStd=True
    )

    scaler_model = scaler.fit(assembled)
    scaled = scaler_model.transform(assembled).cache()

    kmeans = KMeans(
        k=3,
        seed=42,
        featuresCol="features",
        predictionCol="cluster"
    )

    model = kmeans.fit(scaled)
    predictions = model.transform(scaled)

    evaluator = ClusteringEvaluator(
        featuresCol="features",
        predictionCol="cluster",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean"
    )

    silhouette = evaluator.evaluate(predictions)

    print("SILHOUETTE SCORE:", silhouette)

    centers = [
        [float(value) for value in center]
        for center in model.clusterCenters()
    ]

    @F.udf(returnType=DoubleType())
    def distance_to_center(vector, cluster):
        center = centers[int(cluster)]
        return float(sum(
            (float(a) - float(b)) ** 2
            for a, b in zip(vector, center)
        ) ** 0.5)

    predictions = predictions.withColumn(
        "anomaly_score",
        distance_to_center(
            F.col("features"),
            F.col("cluster")
        )
    ).cache()

    threshold = predictions.approxQuantile(
        "anomaly_score", [0.95], 0.0
    )[0]

    predictions = predictions.withColumn(
        "is_statistical_outlier",
        F.col("anomaly_score") > F.lit(threshold)
    ).withColumn(
        "analysis_context",
        F.lit("ACADEMIC_SIMULATION")
    )

    cluster_stats = predictions.groupBy("cluster").agg(
        F.count("*").alias("record_count"),
        F.avg("heart_rate").alias("avg_heart_rate"),
        F.avg("pulse_rate").alias("avg_pulse_rate"),
        F.avg("respiratory_rate").alias("avg_respiratory_rate"),
        F.avg("spo2").alias("avg_spo2"),
        F.avg("anomaly_score").alias("avg_anomaly_score"),
        F.sum(
            F.col("is_statistical_outlier").cast("int")
        ).alias("outlier_count")
    ).orderBy("cluster")

    print("CLUSTER STATISTICS")
    cluster_stats.show(truncate=False)

    outlier_count = predictions.filter(
        F.col("is_statistical_outlier")
    ).count()

    print("Statistical outliers:", outlier_count)
    print("Distance threshold:", threshold)

    evaluation = spark.createDataFrame(
        [(
            "KMeans",
            3,
            total_records,
            float(silhouette),
            float(threshold),
            outlier_count,
            "ACADEMIC_SIMULATION"
        )],
        [
            "model",
            "k",
            "total_records",
            "silhouette_score",
            "distance_threshold",
            "outlier_count",
            "analysis_context"
        ]
    ).withColumn(
        "evaluation_timestamp",
        F.current_timestamp()
    )

    predictions.select(
        "record_id",
        "patient_id",
        *features,
        "cluster",
        "anomaly_score",
        "is_statistical_outlier",
        "analysis_context"
    ).write.mode("overwrite").parquet(
        "s3a://gold/medical_ml_predictions"
    )

    evaluation.write.mode("overwrite").parquet(
        "s3a://gold/medical_ml_evaluation"
    )

    cluster_stats.write.mode("overwrite").parquet(
        "s3a://gold/medical_ml_cluster_stats"
    )

    print("ML PREDICTIONS SAVED TO GOLD")
    print("ML EVALUATION SAVED TO GOLD")
    print("CLUSTER STATISTICS SAVED TO GOLD")
    print("MACHINE LEARNING COMPLETED SUCCESSFULLY")

finally:
    spark.stop()
