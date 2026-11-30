"""Session Spark partagée : connecteur MongoDB + lecture / écriture des collections Atlas."""
import os
import sys

from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv(".env")
MONGO_URI = os.environ["MONGO_URI"]
DB = os.environ.get("MONGO_DB", "youtube")

# Spark lance des workers Python : on force le même interpréteur que le driver.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# Windows : Hadoop exige HADOOP_HOME même si on n'utilise pas HDFS.
# Un dossier vide suffit, car on ne lit et n'écrit que dans MongoDB (pas de fichiers locaux).
if os.name == "nt" and "HADOOP_HOME" not in os.environ:
    _h = os.path.join(os.path.expanduser("~"), "hadoop")
    os.makedirs(os.path.join(_h, "bin"), exist_ok=True)
    os.environ["HADOOP_HOME"] = _h


def spark_session(app):
    return (SparkSession.builder.appName(app)
            .master("local[*]")
            .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0")
            .config("spark.mongodb.read.connection.uri", MONGO_URI)
            .config("spark.mongodb.write.connection.uri", MONGO_URI)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.driver.memory", "2g")
            .getOrCreate())


def read(spark, coll, pipeline=None):
    r = spark.read.format("mongodb").option("database", DB).option("collection", coll)
    if pipeline:
        r = r.option("aggregation.pipeline", pipeline)
    return r.load()


def write(df, coll, partitions=4):
    """Écrase la collection cible (les couches Silver/Gold sont recalculées à chaque exécution)."""
    df = df.cache()          # évite de recalculer toute la chaîne pour le count puis l'écriture
    n = df.count()
    # Écriture en parallèle (1 connexion par partition), lots non ordonnés : MongoDB
    # n'attend pas la fin d'un document pour traiter le suivant.
    (df.repartition(partitions).write.format("mongodb").mode("overwrite")
     .option("database", DB).option("collection", coll)
     .option("ordered", "false").option("maxBatchSize", "2000").save())
    print(f"  -> {coll} : {n} documents", flush=True)
    return df
