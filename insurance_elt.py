from pyspark.sql import SparkSession
from pyspark.sql.functions import sum
from pyspark.sql.functions import col

# Create Spark Session

spark = SparkSession.builder.appName("InsuranceELT").getOrCreate()

# Read customer Table

customers = spark.read.csv("gs://insurance-elt-bucket-srk/raw/customers.csv", header = 'True')

# Read claims Table

claims = spark.read.csv("gs://insurance-elt-bucket-srk/raw/claims.csv", header = 'True')

# Incremental filter

incremental_df = claims.filter(col("claim_date") > "2026-02-03")

incremental_df.show()

# Join datasets

join_df = incremental_df.join(customers,"customer_id","inner")

# prints Schema

join_df.printSchema()

# Aggregate

agg_df = join_df.groupBy("state").agg(sum("claim_amount").alias("total_claim_amount"))

# Show output

agg_df.show()

# Writes to parquet file

agg_df.write.mode("overwrite").parquet("gs://insurance-elt-bucket-srk/curated/state_claims_summary/")

# Writes to BigQuery table

agg_df.write.format("bigquery").option("table", "gcp-elt-496405.insurance_dw.state_claims_summary").option("temporaryGcsBucket", "insurance-elt-bucket-srk").mode("overwrite").save()