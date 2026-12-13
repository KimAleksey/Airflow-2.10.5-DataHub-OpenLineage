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
uv pip install -r requirements-local.txt \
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