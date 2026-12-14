from common import session, save, SILVER, GOLD, F

spark = session('COVID-19 SQL analysis')
clean = spark.read.parquet((SILVER / 'xray_clean').as_uri()).cache()
clean.createOrReplaceTempView('xray')

q1 = spark.sql("""
    SELECT diagnosis,
           COUNT(*) AS images,
           COUNT(DISTINCT patientid) AS patients,
           ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM xray), 2) AS share_pct,
           COUNT(age_observed) AS known_age,
           ROUND(AVG(age_observed), 2) AS mean_age
    FROM xray
    GROUP BY diagnosis
    ORDER BY images DESC
""")
save(q1, GOLD / 'q1')
q1.show(40, False)

q2 = spark.sql("""
    SELECT diagnosis, sex,
           COUNT(*) AS images,
           COUNT(DISTINCT patientid) AS patients,
           ROUND(100.0 * COUNT(*) /
                 SUM(COUNT(*)) OVER (PARTITION BY diagnosis), 2) AS share_pct
    FROM xray
    GROUP BY diagnosis, sex
    ORDER BY diagnosis, images DESC
""")
save(q2, GOLD / 'q2')
q2.show(40, False)

q3 = spark.sql("""
    WITH per_patient AS (
        SELECT diagnosis, patientid, MAX(age_observed) AS age
        FROM xray
        WHERE age_observed IS NOT NULL AND patientid IS NOT NULL
        GROUP BY diagnosis, patientid
    ), ranked AS (
        SELECT *, ROW_NUMBER() OVER (
            PARTITION BY diagnosis ORDER BY age DESC, patientid
        ) AS age_rank
        FROM per_patient
    )
    SELECT diagnosis, patientid, age, age_rank
    FROM ranked
    WHERE age_rank <= 3
    ORDER BY diagnosis, age_rank
""")
save(q3, GOLD / 'q3')
q3.show(40, False)

q4 = spark.sql("""
    SELECT study_month AS month,
           COUNT(*) AS images,
           COUNT(DISTINCT patientid) AS patients,
           SUM(CASE WHEN diagnosis = 'COVID-19' THEN 1 ELSE 0 END) AS covid_images
    FROM xray
    WHERE study_month IS NOT NULL
    GROUP BY study_month
    ORDER BY study_month
""")
save(q4, GOLD / 'q4')
q4.show(40, False)

q5 = spark.sql("""
    SELECT view, diagnosis,
           COUNT(*) AS images,
           ROUND(100.0 * COUNT(*) /
                 SUM(COUNT(*)) OVER (PARTITION BY view), 2) AS share_pct
    FROM xray
    GROUP BY view, diagnosis
    ORDER BY view, images DESC
""")
save(q5, GOLD / 'q5')
q5.show(40, False)

ages = clean.groupBy('age_group').count()
save(ages, GOLD / 'ages')
covid_patients = (clean.filter("diagnosis = 'COVID-19' AND age_observed IS NOT NULL AND patientid IS NOT NULL")
    .groupBy('patientid').agg(F.max('age_observed').alias('age')))
patient_stats = covid_patients.agg(
    F.count('*').alias('patients_with_known_age'),
    F.sum((F.col('age') >= 50).cast('int')).alias('patients_50plus'),
    F.round(100 * F.avg((F.col('age') >= 50).cast('int')), 2).alias('share_50plus_pct')
)

save(patient_stats, GOLD / 'patient_stats')
patient_stats.show()
spark.stop()
