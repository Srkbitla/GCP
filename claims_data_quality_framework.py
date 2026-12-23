from pyspark.sql import SparkSession
from pyspark.sql.functions import col

#Spark Session creation
spark = SparkSession.builder.appName("DataQualityCheck").getOrCreate()

#Read Data
claims = spark.read.csv("gs://insurance-elt-bucket-srk/raw/claims.csv", header = 'True')

#Count Total Records
total_records = claims.count()

print(f"Total_records:{total_records}")


#Null Validation
null_df = claims.filter(col("customer_id").isNull())

null_df.show()

#Invalid Amount Validation
invalid_amt = claims.filter(col("claim_amount").cast("double") < 0 )

invalid_amt.show()

#Duplicate Validation
duplicate_def = claims.groupBy("claim_id").count().filter(col("count") > 1 )

duplicate_def.show()

#Build Good Records Dataset
good_rec_def = claims.filter(col("customer_id").isNotNull()).filter(col("claim_amount").cast("double") >= 0 )

good_rec_def.show()

#Build Bad Records Dataset
bad_rec_def = claims.filter(col("customer_id").isNull()).union(claims.filter(col("claim_amount").cast("double") < 0 ))

bad_rec_def.show()

#Write Good Records
good_rec_def.write.mode("overwrite").parquet("gs://insurance-elt-bucket-srk/curated/good_records/")

#Write Bad Records
bad_rec_def.write.mode("overwrite").parquet("gs://insurance-elt-bucket-srk/curated/bad_records/")

#Add Audit Logging
print(f"Total_records: {total_records}")

print(f"Good_records: {good_rec_def.count()}")

print(f"Bad_records: {bad_rec_def.count()}")

