"""Test : Spark lit-il bien MongoDB Atlas ?  python spark/test_connexion.py"""
from common import spark_session, read

spark = spark_session("test")
spark.sparkContext.setLogLevel("ERROR")
df = read(spark, "channel_snapshots")
df.select("ts", "subscribers", "views").orderBy("ts").show(3)
print("OK :", df.count(), "relevés de chaîne lus par Spark")
spark.stop()
