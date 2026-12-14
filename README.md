# Анализ метаданных рентгенограмм COVID-19

Итоговый проект по дисциплине "Инфраструктура Big Data".

## Запуск

Необходимы Java 17, Python и JupyterLab. Использовались WSL, Python 3.14.4 и Spark 4.0.1. Для нового окружения с PySpark 4.0.1 рекомендуется Python 3.11 или 3.12.

```bash
python -m pip install -r requirements.txt
python -m jupyter lab
```

Открыть `analysis.ipynb` и выполнить все ячейки. CSV загружается автоматически. При отсутствии доступа к GitHub поместить `metadata.csv` в каталог `data`.

## Файлы

- `analysis.ipynb` - анализ данных, SQL-запросы, графики и выводы.
- `presentation.pdf` - презентация.
- `requirements.txt` - зависимости.
- `results/xray_clean` - очищенные метаданные в Parquet.
- `results/covid_50plus` - результат фильтрации в Parquet.

## Архитектура

Bronze: исходный CSV и EDA. Silver: очистка данных, UDF и Parquet. Gold: SQL-запросы, целевая выборка и визуализация. Spark выполняется локально в режиме `local[2]`.

Источник: [COVID-19 Chest X-Ray Dataset](https://github.com/ieee8023/covid-chestxray-dataset).

## Контейнерное исполнение

Для автоматизированной обработки данных используется Docker Compose, кластер Apache Spark с двумя рабочими узлами и Apache Airflow. Инструкция по развёртыванию и запуску приведена в `infrastructure/README.md`.
