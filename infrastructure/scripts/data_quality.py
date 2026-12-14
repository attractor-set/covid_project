from common import session, read_raw, save, GOLD, F

spark = session('COVID-19 data quality')
raw = read_raw(spark).cache()
n = raw.count()
assert n > 0
missing = raw.agg(*[
    F.sum(F.col(c).isNull().cast('int')).alias(c) for c in raw.columns
]).first().asDict()
report = spark.createDataFrame(
    [(c, int(v), round(100 * v / n, 2)) for c, v in missing.items()],
    ['field', 'missing', 'missing_pct']
)
save(report, GOLD / 'missing')
unique = raw.dropDuplicates()
age = unique.withColumn('age_num', F.expr('try_cast(age AS DOUBLE)'))
anomalies = age.filter(F.col('age').isNotNull() &
    (F.col('age_num').isNull() | ~F.col('age_num').between(0, 120)))
save(anomalies.select('patientid', 'filename', 'age'), GOLD / 'age_anomalies')
save(unique.groupBy('folder', 'filename').count().filter('count > 1'), GOLD / 'image_duplicates')
print('Records:', n, 'Duplicates:', n - unique.count())
report.orderBy(F.desc('missing_pct')).show(40, False)
spark.stop()
