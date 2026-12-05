from databricks.connect import DatabricksSession
from pyspark.sql import functions as F
spark = DatabricksSession.builder.profile("lab1").serverless().getOrCreate()
AIRBNB_PATH  = "/Volumes/94290_lab/course_data/airbnb/airbnb_1_12_parquet"
BOOKING_PATH = "/Volumes/94290_lab/course_data/booking/booking_1_9.parquet"
airbnb_df  = spark.read.parquet(AIRBNB_PATH)
booking_df = spark.read.parquet(BOOKING_PATH)
