# Инфраструктура COVID-19

Локальный учебный кластер Spark Standalone: Master и два Worker. Airflow запускает пять задач DAG covid_monitoring последовательно. Driver работает в контейнере Airflow (client mode). Все контейнеры имеют одинаковую версию Python и PySpark и доступ к общему каталогу workspace.

## Cоздание файла .env

```bash
cd infrastructure
printf 'HOST_UID=%s\nHOST_GID=%s\n' \
    "$(id -u)" "$(id -g)" > .env
docker compose up -d --build
```

## Запуск

Из каталога infrastructure:

```bash
docker compose up -d --build
docker compose ps
docker compose logs -f airflow
```

Airflow: http://localhost:8080 (admin, пароль создается при первом запуске; `docker compose exec airflow cat /workspace/airflow/standalone_admin_password.txt`). Spark Master: http://localhost:8081. Если порты заняты, укажите AIRFLOW_PORT и SPARK_UI_PORT в .env.

После запуска Airflow включите DAG covid_monitoring и запустите его вручную через интерфейс. Или выполните:

```bash
docker compose exec airflow airflow dags unpause covid_monitoring
docker compose exec airflow airflow dags trigger covid_monitoring
```

Результаты: workspace/bronze (CSV), workspace/silver (очищенный Parquet), workspace/gold (контроль качества, пять SQL-агрегатов, выборка COVID-19, возрастные группы и графики). При повторном запуске используются тот же CSV и перезаписываются результаты. Для обновления исходных данных замените CSV между запусками DAG.

```bash
docker compose down
```

Данные остаются в workspace. Airflow standalone использует SQLite и SequentialExecutor, это учебный локальный режим, не production. Общий каталог на одном хосте заменяет распределенное хранилище; HDFS не используется. Многострочный CSV читается одной задачей, последующие группировки выполняются на Spark Worker. Для запуска рекомендуется выделить Docker не менее 6-8 ГБ ОЗУ.
