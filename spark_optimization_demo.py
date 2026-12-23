from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, broadcast

#Spark Session Creation: 
spark = SparkSession.builder.appName("SparkOptimizationDemo").getOrCreate()

#Read Input Files From GCS
customers = spark.read.csv("gs://insurance-elt-bucket-srk/raw/customers.csv", header = 'True')

claims = spark.read.csv("gs://insurance-elt-bucket-srk/raw/claims.csv", header = 'True')

#Verify Schema
customers.printSchema()

claims.printSchema()

#Implement Cache
claims.cache()

claims.count()

#Broadcast Join

join_df = claims.join(broadcast(customers),"customer_id","inner")

#Verify Output
join_df.show()

#Check Execution Plan
join_df.explain(True)

#Aggregate Data

agg_df = join_df.groupBy("state").agg(sum("claim_amount").alias("total_claim_amount"))

#Verify Output
agg_df.show()

#Reduce Output Files
final_df = agg_df.coalesce(1)

#Write Output

final_df.write.mode("overwrite").parquet("gs://insurance-elt-bucket-srk/optimized_output/")


# Write to BigQuery
final_df.write \
    .format("bigquery") \
    .option(
        "table",
        "gcp-elt-496405.insurance_dw.state_claims"
    ) \
    .mode("overwrite") \
    .save()

print("Pipeline executed successfully!")