from pathlib import Path
from pyspark.sql import SparkSession, functions as F

ROOT = Path('/workspace')
BRONZE = ROOT / 'bronze'
SILVER = ROOT / 'silver'
GOLD = ROOT / 'gold'
for path in (BRONZE, SILVER, GOLD):
    path.mkdir(parents=True, exist_ok=True)


def session(name):
    spark = (SparkSession.builder
        .appName(name)
        .master('spark://spark-master:7077')
        .config('spark.driver.host', 'airflow')
        .config('spark.driver.bindAddress', '0.0.0.0')
        .config('spark.executor.memory', '768m')
        .config('spark.executor.cores', '1')
        .config('spark.cores.max', '2')
        .config('spark.hadoop.fs.defaultFS', 'file:///')
        .config('spark.sql.shuffle.partitions', '8')
        .config('spark.pyspark.python', '/usr/local/bin/python')
        .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    return spark


def read_raw(spark):
    raw = spark.read.csv(
        (BRONZE / 'metadata.csv').as_uri(), header=True,
        multiLine=True, quote='"', escape='"', mode='FAILFAST'
    )
    markers = ['', 'na', 'n/a', 'nan', 'null', 'none', 'unknown', 'not reported', '?']
    return raw.select(*[
        F.when(F.lower(F.trim(F.col(c))).isin(markers), None)
        .otherwise(F.trim(F.col(c))).alias(c)
        for c in raw.columns
    ])


def save(frame, path):
    frame.write.mode('overwrite').parquet(path.as_uri(), compression='snappy')
