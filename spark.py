from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("SocketStreaming") \
    .getOrCreate()

# قراءة stream من socket
lines = spark.readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

# تقسيم الكلمات
words = lines.select(F.explode(F.split(F.col("value"), " ")).alias("word"))

# حساب الكلمات
wordCounts = words.groupBy("word").count()

# إخراج النتائج في console
query = wordCounts.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

query.awaitTermination()