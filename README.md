# Airflow 2.10.5 + DataHub: тест OpenLineage

Локальный стенд: смотрим, какой lineage из Airflow доезжает до DataHub.
Пароли открытые, авторизация в GMS выключена, поэтому только для локальной машины.

## Требования

- Docker с Compose 2.23+, выделено 8–10 ГБ памяти
- [uv](https://docs.astral.sh/uv/) для локального окружения

## Запуск стенда

Из папки проекта:

```bash
docker compose build
docker compose up -d
docker compose ps
```

| Сервис  | Адрес                 | Логин / пароль    |
|---------|-----------------------|-------------------|
| Airflow | http://localhost:8081 | admin / admin     |
| DataHub | http://localhost:9002 | datahub / datahub |

## Локальное окружение (для IDE)

```bash
uv python install 3.12
uv venv --python 3.12 --managed-python
source .venv/bin/activate
uv pip install -r requirements.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt"
```

В Docker используется Python 3.11, локально 3.12. Если нужны одинаковые версии,
замените `3.12` на `3.11` в командах выше.

## Проверка lineage

1. В Airflow включите `openlineage_demo`, нажмите **Trigger** и дождитесь зелёных тасок.
2. В DataHub найдите `customer_revenue`, на вкладке **Lineage** раскройте граф
   до `raw.customers` и `raw.orders`.
3. Проверьте, есть ли таски, запуски и связи по колонкам
   (например, `revenue` ← `raw.orders.amount`). Отсутствие колонок тоже результат теста.
4. Запустите `openlineage_manual` (lineage задан через `inlets`/`outlets`)
   и найдите `order_totals`.

## Что проверить дальше

- CTE, `SELECT *`, временные таблицы, `MERGE` и `INSERT ... ON CONFLICT`
- `PythonOperator` с `PostgresHook` без `inlets`/`outlets` и с ними
- Упавший таск: как его статус виден в DataHub
- Два DAG, где второй читает таблицу первого: склеится ли граф

| Кейс | Таблицы видны | Колонки видны | Комментарий |
|------|---------------|---------------|-------------|
|      |               |               |             |

## Если в DataHub пусто

```bash
docker compose exec airflow-scheduler airflow dags list-runs -d openlineage_demo
docker compose exec airflow-scheduler airflow config get-value openlineage transport
docker compose exec airflow-scheduler sh -c 'grep -rniE "openlineage|lineage" /opt/airflow/logs | tail -30'
docker compose logs datahub-gms | grep -E "ERROR|WARN" | tail -30
```

## Остановка

```bash
docker compose down      # данные сохраняются
docker compose down -v   # удалить и данные
```

## Какие операторы поддерживают OpenLineage

Зависит от версии провайдера, а полезность lineage сильно различается. Формально события отправляют все операторы (кроме отключённых и пропущенных, вроде `EmptyOperator`), но входные и выходные датасеты заполняют не все.

| Что | Что получите в lineage |
|---|---|
| `SQLExecuteQueryOperator` с Postgres, MySQL, Redshift, Snowflake, Trino и другими поддерживаемыми БД | Таблицы, часто и колонки, из разбора SQL |
| Операторы BigQuery, GCS, S3, SFTP и ряд других из провайдеров | Зависит от конкретного оператора |
| `PythonOperator`, `BashOperator` | В основном метаданные и исходный код; это «чёрный ящик», датасеты надо задавать через `inlets`/`outlets` или получать из поддерживаемых хуков |
| `SparkSubmitOperator` | Связь с родительской джобой; сам lineage даёт OpenLineage listener внутри Spark |
| Свои операторы | Ничего о датасетах, пока не реализуете `get_openlineage_facets_on_*` |

Для вашего стека отдельно проверьте ClickHouse: насколько я знаю, штатной поддержки разбора lineage для него, как для Postgres, нет. Скорее всего понадобится ручная разметка или свой extractor. dbt тоже обычно подключают отдельно, через `openlineage-dbt` или Cosmos.

Актуальный перечень есть на странице [Supported classes](https://airflow.apache.org/docs/apache-airflow-providers-openlineage/stable/supported_classes.html), но она описывает свежий провайдер, а у вас на Airflow 2.10.5 он старее. Смотрите версию своего:

```bash
docker compose exec airflow-scheduler airflow providers list | grep openlineage
```

и открывайте документацию именно для неё, подставив номер вместо `stable` в адресе.