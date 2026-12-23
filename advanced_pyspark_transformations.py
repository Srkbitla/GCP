from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    split,
    explode,
    collect_list,
    collect_set,
    when,
    col,
    upper,
    udf
)
from pyspark.sql.types import StringType

# ==========================================================
# Create Spark Session
# ==========================================================

spark = SparkSession.builder \
    .appName("AdvancedPySparkTransformations") \
    .getOrCreate()

# Enable Adaptive Query Execution (AQE)
spark.conf.set("spark.sql.adaptive.enabled", "true")

print("===== Advanced PySpark Transformations Started =====")

# ==========================================================
# Read Input File
# ==========================================================

df = spark.read \
    .option("header", True) \
    .csv("gs://insurance-elt-bucket-srk/raw/advanced_policy.csv")

print("===== Input Schema =====")
df.printSchema()

print("===== Input Data =====")
df.show(truncate=False)

# ==========================================================
# 1. SPLIT()
# ==========================================================

print("===== SPLIT FUNCTION =====")

split_df = df.withColumn(
    "coverage_array",
    split(col("coverages"), ",")
)

split_df.show(truncate=False)

# ==========================================================
# 2. EXPLODE()
# ==========================================================

print("===== EXPLODE FUNCTION =====")

explode_df = split_df.withColumn(
    "coverage",
    explode(col("coverage_array"))
)

explode_df.show(truncate=False)

# ==========================================================
# 3. collect_list()
# ==========================================================

print("===== collect_list() =====")

coverage_list_df = explode_df.groupBy("state").agg(
    collect_list("coverage").alias("coverage_list")
)

coverage_list_df.show(truncate=False)

# ==========================================================
# 4. collect_set()
# ==========================================================

print("===== collect_set() =====")

coverage_set_df = explode_df.groupBy("state").agg(
    collect_set("coverage").alias("coverage_set")
)

coverage_set_df.show(truncate=False)

# ==========================================================
# 5. Python UDF
# ==========================================================

print("===== UDF Example =====")

def premiums_category(premiums):

    if float(premiums) >= 50000:
        return "High"

    return "Normal"

category_udf = udf(
    premiums_category,
    StringType()
)

udf_df = explode_df.withColumn(
    "premiums_category_udf",
    category_udf(col("premiums"))
)

udf_df.show()

# ==========================================================
# 6. Built-in Function (Preferred)
# ==========================================================

print("===== Built-in Function Example =====")

builtin_df = explode_df.withColumn(
    "premiums_category",
    when(
        col("premiums").cast("double") >= 50000,
        "High"
    ).otherwise("Normal")
)

builtin_df.show()

# ==========================================================
# 7. Another Built-in Function
# ==========================================================

print("===== upper() Function =====")

upper_df = builtin_df.withColumn(
    "coverages_upper",
    upper(col("coverages"))
)

upper_df.show()

# ==========================================================
# 8. Explain Plan
# ==========================================================

print("===== Execution Plan =====")

upper_df.explain(True)


# ============================================
# Write Curated Parquet to GCS
# ============================================

print("Writing Parquet Output...")

upper_df.write \
    .mode("overwrite") \
    .parquet(
        "gs://insurance-elt-bucket-srk/advanced_output/"
    )

print("Parquet Successfully Written")

# ============================================
# Write to BigQuery
# ============================================

print("Loading Data into BigQuery...")

upper_df.write \
    .format("bigquery") \
    .option(
        "table",
        "gcp-elt-496405.insurance_dw.advanced_policy"
    ) \
    .option("temporaryGcsBucket", "insurance-elt-bucket-srk") \
    .mode("overwrite") \
    .save()

print("BigQuery Load Completed Successfully")

# ==========================================================
# Stop Spark
# ==========================================================

spark.stop()

print("===== Pipeline Completed Successfully =====")