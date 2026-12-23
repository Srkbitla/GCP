from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number
from pyspark.sql.functions import col


#Spark Session
spark = SparkSession.builder.appName("WindowFunction").getOrCreate()

#Read files from GCS
claims = spark.read.csv("gs://insurance-elt-bucket-srk/raw/claims.csv", header = 'True')

#Count Before Deduplication
print("Before Dedup:", claims.count())

#Remove Duplicates
dedub = claims.dropDuplicates()

print("After Dedup", dedub.count())

#Window Function
window_spec = Window.partitionBy("customer_id").orderBy(col("claim_date").desc())

latest_claims = dedub.withColumn("rn", row_number().over(window_spec))

latest_claims.show()

#Keep Latest Record Only
latest_rec = latest_claims.filter(col("rn")==1)

latest_rec.show()
