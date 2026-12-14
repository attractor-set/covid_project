import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from common import session, GOLD

spark = session('COVID-19 visualization')
q1 = spark.read.parquet((GOLD / 'q1').as_uri()).orderBy('images', ascending=False).toPandas()
q4 = spark.read.parquet((GOLD / 'q4').as_uri()).orderBy('month').toPandas()
q5 = spark.read.parquet((GOLD / 'q5').as_uri()).toPandas()
ages = spark.read.parquet((GOLD / 'ages').as_uri()).toPandas().set_index('age_group')

plt.figure(figsize=(8, 5))
wedges, _ = plt.pie(q1['images'], startangle=90)
labels = [f'{name} - {count / q1["images"].sum():.1%}'
          for name, count in zip(q1['diagnosis'], q1['images'])]
plt.legend(wedges, labels, loc='center left', bbox_to_anchor=(0.95, 0.5))
plt.title('Распределение снимков по диагнозам')
plt.tight_layout()
plt.savefig(GOLD / 'diagnoses.png', dpi=150, bbox_inches='tight')
plt.close()

order = ['0-17', '18-34', '35-49', '50-64', '65+', 'Неизвестно']
ages = ages.reindex(order, fill_value=0)
ax = ages['count'].plot.bar(figsize=(8, 4), color='#287c85', rot=0)
ax.bar_label(ax.containers[0])
ax.set(ylabel='Снимки', xlabel='Возрастная группа', title='Возрастная структура')
ax.margins(y=0.15)
plt.tight_layout()
plt.savefig(GOLD / 'ages.png', dpi=150, bbox_inches='tight')
plt.close()

monthly = q4.copy()
monthly['month'] = pd.to_datetime(monthly['month'])
recent = monthly[monthly['month'] >= '2019-11-01'].set_index('month')
# Пропущенные календарные месяцы оставляем NaN (разрыв линии).
if not recent.empty:
    recent = recent.asfreq('MS')
    recent[['images', 'covid_images']].plot(marker='o', figsize=(9, 4))
    plt.legend(['Все диагнозы', 'COVID-19'])
    plt.xlabel('Месяц исследования')
    plt.ylabel('Число снимков')
    plt.title('Временной профиль коллекции с ноября 2019 года')
    plt.tight_layout()
    plt.savefig(GOLD / 'monthly.png', dpi=150, bbox_inches='tight')
    plt.close()

views = q5.pivot(index='view', columns='diagnosis', values='images').fillna(0)
plt.figure(figsize=(12, 6))
sns.heatmap(views, annot=True, fmt='.0f', cmap='Blues', cbar_kws={'label': 'Снимки'})
plt.xlabel('Диагноз')
plt.ylabel('Проекция')
plt.title('Распределение диагнозов по проекциям')
plt.xticks(rotation=20, ha='right')
plt.tight_layout()
plt.savefig(GOLD / 'views.png', dpi=150, bbox_inches='tight')
plt.close()

spark.stop()
