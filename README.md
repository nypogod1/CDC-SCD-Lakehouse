# CDC-SCD-Lakehouse
# Отчёт по практической №2

## 1. Вариант и задача

| Поле | Значение |
|---|---|
| ФИО (как в VK Education) | **<<ВПИШИ>>** |
| Тема | 1 — CDC → SCD → Lakehouse |
| Состав решения | PostgreSQL (источник) → Debezium → Kafka → Spark Structured Streaming (микробатч, SCD Type 2) → Iceberg на MinIO → Trino |
| Данные, объем | таблица `accounts` (счета: владелец, адрес, статус), стартово 2 строки + демо-изменения (переезд, смена владельца, смена статуса, вставка, удаление). Учебный объём, десятки событий |

**Задача:** в операционной PostgreSQL записи меняются, а бухгалтерии и аналитикам нужна история «на дату». Тяжёлые SELECT по источнику недопустимы.

## 2. Источники и способы сбора

| Источник | Тип | Способ сбора |
|---|---|---|
| PostgreSQL, таблица `accounts` | CDC | Debezium читает WAL через логическую репликацию (`pgoutput`), `REPLICA IDENTITY FULL`, чтобы в событии были `before` и `after`. Запросов к таблице нет, нагрузка на источник минимальна. Первичный снимок (`snapshot.mode=initial`) выполняется один раз. |
| Kafka-топик `pg.public.accounts` | поток | Буфер между источником и потребителем: развязывает скорости, хранит события, позволяет перечитать с нужного offset. |

Почему не batch SELECT по `updated_at`: пропускает удаления и промежуточные изменения между запусками и нагружает источник.

## 3. Архитектура

![architecture](architecture.png)

Исходник: `architecture.drawio`. Стрелки подписаны, есть легенда цветов, висящих блоков нет.
Блоки из курса: **CDC (Debezium→Kafka), SCD Type 2, микробатч-streaming (Spark SS), Lakehouse (Iceberg/MinIO/Trino)**.

**Выбор типа SCD:**
- Type 1 отвергнут: перезаписывает значение, история теряется, а нужна именно история.
- **Type 2 выбран:** каждая версия строки хранится с `valid_from`, `valid_to`, `is_current`; запрос «на дату» — простой диапазон.
- Type 6 избыточен: текущее значение в каждой исторической строке здесь никому не нужно, его легко получить фильтром `is_current`.

**Микробатч vs непрерывный streaming:** выбран микробатч (10 с). Аналитике и бухгалтерии не нужна задержка в миллисекунды, зато MERGE пачкой дешевле, чем по одной записи, и создаёт меньше мелких файлов в Iceberg. Offsets хранятся в checkpoint.

## 4. Docker — что поднялось (честно)

| Блок | Статус |
|---|---|
| PostgreSQL (source-db) | **<<реализовано / нет>>** |
| Kafka (KRaft) | <<...>> |
| Debezium Connect | <<...>> |
| MinIO + bucket warehouse | <<...>> |
| Iceberg JDBC-каталог (catalog-db) | <<...>> |
| Spark SS → SCD2 | <<...>> |
| Trino | <<...>> |

Порядок запуска:

```bash
docker compose up -d
docker ps                                   # вставить вывод сюда

# регистрируем коннектор
curl -X POST -H "Content-Type: application/json" \
     --data @connector/accounts.json http://localhost:8083/connectors
curl http://localhost:8083/connectors/accounts-connector/status

# смотрим сырые события CDC
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server kafka:9092 --topic pg.public.accounts --from-beginning

# делаем изменения в источнике (по одному, с паузой ~15 с)
docker compose exec source-db psql -U app -d shop
#   -> команды из sql/demo_changes.sql

# проверяем результат
docker compose exec trino trino
#   -> запросы из sql/trino_queries.sql
```

Вывод `docker ps`, вывод Trino с таблицей версий и скриншоты — **<<вставить после своего запуска>>**.
Что не получилось и почему — **<<описать честно>>**.

## 5. Путь данных

| Шаг | Для чего | Результат |
|---|---|---|
| 1. Изменение в PostgreSQL (UPDATE/INSERT/DELETE) | Источник правды, приложение работает как обычно | Запись в WAL |
| 2. Debezium читает WAL | Захват изменений без SELECT по таблице | Событие `op`(c/u/d/r), `before`, `after`, `ts_ms` |
| 3. Kafka-топик | Буфер и повторное чтение | Упорядоченный по ключу лог событий |
| 4. Spark SS, микробатч 10 с | Для каждого ключа упорядочить события по `ts_ms`, `valid_to` = время следующего события | Набор версий строки |
| 5. MERGE + append в Iceberg | Закрыть прежнюю текущую версию (`is_current=false`, `valid_to`), вставить новые; `d` только закрывает | Таблица `dim_account_scd2` с историей |
| 6. Trino | SQL-доступ аналитиков | Ответ «кто был владельцем на 1 марта» условием `valid_from <= дата < valid_to` |

## 6. Выводы

<<Напиши своими словами: что стало понятно про CDC и SCD2, что было сложно (например, `REPLICA IDENTITY FULL`, порядок событий внутри батча, удаления), что бы улучшил.>>

Известные ограничения моей реализации: джоб не идемпотентен при повторной обработке одного батча после сбоя (append после MERGE); поздние события (out-of-order между батчами) не обрабатываются; checkpoint лежит в локальной папке.
