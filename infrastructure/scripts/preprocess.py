import re
from datetime import datetime
from common import session, read_raw, save, SILVER, GOLD, F

spark = session('COVID-19 preprocessing')
unique = read_raw(spark).dropDuplicates()

@F.udf(returnType='string')
def diagnosis_group(value):
    if not value or value.lower() == 'todo':
        return 'Неизвестно'
    value = value.lower()
    if re.search(r'\bcovid[\s_-]*19\b|\bsars[\s_-]*cov[\s_-]*2\b', value):
        return 'COVID-19'
    if value in ('normal', 'no finding', 'no findings', 'healthy'):
        return 'Без находок'
    if 'pneumonia' in value or 'pneumonitis' in value:
        return 'Другая пневмония'
    return 'Прочие'

@F.udf(returnType='string')
def age_group(age):
    if age is None:
        return 'Неизвестно'
    if age < 18:
        return '0-17'
    if age < 35:
        return '18-34'
    if age < 50:
        return '35-49'
    if age < 65:
        return '50-64'
    return '65+'

xray = unique.filter(F.regexp_replace(F.lower('modality'), r'[^a-z]', '').isin('xray', 'radiograph'))
print('Рентгенограмм:', xray.count())

clean = xray.select(
    'patientid', 'folder', 'filename', 'modality',
    F.col('age').alias('age_raw'), F.col('sex').alias('sex_raw'),
    F.col('finding').alias('finding_raw'), F.col('view').alias('view_raw'),
    F.col('date').alias('date_raw')
).withColumn('diagnosis', diagnosis_group('finding_raw'))

clean = clean.withColumn('sex',
    F.when(F.upper('sex_raw').isin('M', 'MALE'), 'M')
     .when(F.upper('sex_raw').isin('F', 'FEMALE'), 'F')
     .otherwise('Неизвестно')
)

view = F.upper(F.regexp_replace('view_raw', r'\s+', ' '))
clean = clean.withColumn('view',
    F.when(view.isin('PA', 'AP'), view)
     .when(view.isin('APS', 'AP SUPINE', 'SUPINE'), 'AP Supine')
     .when(view.isin('L', 'LAT', 'LATERAL'), 'Lateral')
     .when(view.isNull(), 'Неизвестно')
     .otherwise('Прочие')
)
clean.groupBy('finding_raw', 'diagnosis').count().orderBy(F.desc('count')).show(40, False)

clean = clean.withColumn('age_observed', F.expr('try_cast(age_raw AS DOUBLE)'))
clean = clean.withColumn('age_observed',
    F.when(F.col('age_observed').between(0, 120), F.col('age_observed'))
)
medians = clean.approxQuantile('age_observed', [0.5], 0.0)
median_age = medians[0] if medians else None
clean = (clean
    .withColumn('age_imputed', F.col('age_observed').isNull())
    .withColumn('age_filled', F.coalesce('age_observed', F.lit(median_age).cast('double')))
    .withColumn('age_group', age_group('age_observed'))
)
print('Медиана:', median_age)
clean.groupBy('age_imputed').count().show()

@F.udf(returnType='struct<study_month:date, date_precision:string>')
def parse_month(value):
    if not value:
        return None, 'missing'
    if re.fullmatch(r'\d{4}', value):
        return None, 'year'

    formats = [
        '%Y-%m-%d', '%B %d, %Y', '%b %d, %Y',
        '%B %d %Y', '%b %d %Y', '%d %B %Y', '%d %b %Y',
        '%m/%d/%Y', '%m/%d/%y', '%Y-%m', '%B %Y', '%b %Y'
    ]
    for fmt in formats:
        try:
            parsed = datetime.strptime(value, fmt).date()
        except ValueError:
            continue
        if 1900 <= parsed.year <= datetime.now().year:
            precision = 'day' if '%d' in fmt else 'month'
            return parsed.replace(day=1), precision
    return None, 'invalid'

clean = (clean.withColumn('parsed', parse_month('date_raw'))
    .withColumn('study_month', F.col('parsed.study_month'))
    .withColumn('date_precision', F.col('parsed.date_precision'))
    .drop('parsed')
    .cache()
)
clean.groupBy('date_precision').count().show()
clean.filter("date_precision = 'invalid'").groupBy('date_raw').count().show(truncate=False)

save(clean, SILVER / 'xray_clean')
filtered = clean.filter(
    (F.col('diagnosis') == 'COVID-19') &
    (F.col('age_observed') >= 50) &
    F.col('view').isin('PA', 'AP', 'AP Supine') &
    F.col('study_month').isNotNull()
)
print('Снимков после фильтрации:', filtered.count())


save(filtered, GOLD / 'covid_50plus')
assert spark.read.parquet((SILVER / 'xray_clean').as_uri()).count() == clean.count()
assert spark.read.parquet((GOLD / 'covid_50plus').as_uri()).count() == filtered.count()
spark.stop()
