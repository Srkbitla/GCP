from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, to_date
from pyspark.sql.types import *

# Create Spark Session
spark = SparkSession.builder \
    .appName("InsuranceELT") \
    .getOrCreate()

# Define customer schema
customer_schema = StructType([
    StructField("customer_id", IntegerType(), True),
    StructField("customer_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("updated_date", StringType(), True)
])

# Define claims schema
claims_schema = StructType([
    StructField("claim_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("policy_id", IntegerType(), True),
    StructField("claim_amount", DoubleType(), True),
    StructField("claim_status", StringType(), True),
    StructField("claim_date", StringType(), True)
])

# Read customer table
customers = spark.read \
    .format("csv") \
    .schema(customer_schema) \
    .option("header", "true") \
    .load("gs://insurance-elt-bucket-srk/raw/customers.csv")

# Read claims table
claims = spark.read \
    .format("csv") \
    .schema(claims_schema) \
    .option("header", "true") \
    .load("gs://insurance-elt-bucket-srk/raw/claims.csv")

# Convert string to DATE datatype
claims = claims.withColumn(
    "claim_date",
    to_date(col("claim_date"), "dd-MM-yyyy")
)

# Incremental filter
incremental_df = claims.filter(
    col("claim_date") > "2026-02-03"
)

print("Incremental Records:")
incremental_df.show()

# Join datasets
join_df = incremental_df.join(
    customers,
    "customer_id",
    "inner"
)

# Print schema
print("Joined Schema:")
join_df.printSchema()

# Aggregate total claim amount by state
agg_df = join_df.groupBy("state").agg(
    sum("claim_amount").alias("total_claim_amount")
)

# Show output
print("Aggregated Output:")
agg_df.show()

# Write to parquet
agg_df.write \
    .mode("overwrite") \
    .parquet("gs://insurance-elt-bucket-srk/curated/state_claims_summary/")

# Write to BigQuery
agg_df.write \
    .format("bigquery") \
    .option(
        "table",
        "gcp-elt-496405.insurance_dw.state_claims_summary"
    ) \
    .mode("overwrite") \
    .save()

print("Pipeline executed successfully!")