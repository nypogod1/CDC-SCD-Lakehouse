# Отчёт по практической №2

## 1. Вариант и задача

| Поле | Значение |
|---|---|
| ФИО | Власов Григорий Константинович |
| Тема | 1 — CDC → SCD → Lakehouse |
| Состав решения | PostgreSQL (источник) → Debezium (Kafka Connect) → Kafka → Spark Structured Streaming (микробатч, SCD Type 2) → Apache Iceberg на MinIO (JDBC-каталог в PostgreSQL) → Trino |
| Данные, объем | Таблица `accounts` (счета: владелец, адрес, статус). Старт: 2 записи, затем 5 изменений (3 UPDATE, 1 INSERT, 1 DELETE). Всего 7 CDC-событий, 6 версий в итоговой SCD2-таблице. Объём учебный. |

**Задача.** В операционной PostgreSQL записи меняются (переезд, смена владельца, смена статуса). Бухгалтерии и аналитикам нужна история «на дату», например «кто был владельцем счёта на 1 марта». Тяжёлые SELECT по источнику недопустимы.

## 2. Источники и способы сбора

| Источник | Тип | Способ сбора |
|---|---|---|
| PostgreSQL, таблица `public.accounts` | CDC | Debezium читает WAL через логическую репликацию (`wal_level=logical`, плагин `pgoutput`). Для таблицы включён `REPLICA IDENTITY FULL`, поэтому в событии `update`/`delete` есть полное состояние `before`. Нагрузки SELECT на источник нет. Первичный снимок (`snapshot.mode=initial`) выполняется один раз и даёт события `op=r`. |
| Kafka-топик `pg.public.accounts` | поток | Буфер между источником и потребителем. Хранит события по порядку, даёт возможность перечитать их с начала. Spark читает его с `startingOffsets=earliest`. |

Почему не обычный batch по `updated_at`: он пропускает удаления и промежуточные изменения между запусками и нагружает источник запросами. CDC этих проблем лишён.

## 3. Архитектура

![architecture](architecture.png) png схему смотреть в файле отчет.md

Исходник: `architecture.drawio`. Стрелки подписаны, есть легенда цветов, висящих блоков нет.

Блоки из курса: **CDC (Debezium → Kafka)**, **SCD Type 2**, **микробатч-стриминг (Spark Structured Streaming)**, **Lakehouse (Iceberg + MinIO + Trino)**.

**Выбор типа SCD.**
- Type 1 не подходит: перезаписывает значение, история теряется, а нужна именно история.
- **Type 2 выбран:** каждая версия строки хранится отдельно с `valid_from`, `valid_to`, `is_current`. Запрос «на дату» это простое условие `valid_from <= дата < valid_to`.
- Type 6 избыточен: хранение текущего значения в каждой исторической строке здесь не нужно, текущее состояние получается фильтром `is_current = true`.

**Микробатч или непрерывный streaming.** Выбран микробатч (триггер 10 с). Аналитике и бухгалтерии не нужна задержка в миллисекунды. Зато MERGE пачкой дешевле, чем по одной записи, и создаёт меньше мелких файлов в Iceberg. Позиция чтения хранится в checkpoint.

## 4. Docker — что поднялось (честно)

| Блок | Статус |
|---|---|
| PostgreSQL (`source-db`, `wal_level=logical`) | реализовано |
| Debezium Connect + коннектор `accounts-connector` | реализовано (статус RUNNING) |
| Kafka (KRaft, топик `pg.public.accounts`) | реализовано (7 событий) |
| Spark Structured Streaming → SCD Type 2 | реализовано (после исправления ошибки, см. ниже) |
| MinIO (хранилище Iceberg, бакет `warehouse`) | реализовано (через зеркальный образ) |
| Iceberg JDBC-каталог (`catalog-db`) | реализовано |
| Trino | реализовано (запросы к SCD2-таблице работают) |

### Как запускалось

```bash
docker compose up -d
docker ps
```

Вывод `docker ps` (7 контейнеров):

```
NAMES                    IMAGE                          STATUS                  PORTS
practica2-source-db-1    postgres:16                    Up                      5432/tcp
practica2-connect-1      quay.io/debezium/connect:2.7   Up                      0.0.0.0:8083->8083/tcp
practica2-spark-scd2-1   apache/spark:3.5.1             Up                      
practica2-trino-1        trinodb/trino:455              Up (healthy)            0.0.0.0:8080->8080/tcp
practica2-catalog-db-1   postgres:16                    Up                      5432/tcp
practica2-kafka-1        apache/kafka:3.7.0             Up                      0.0.0.0:9092->9092/tcp
practica2-minio-1        netvark/minio:latest           Up (healthy)            0.0.0.0:9000-9001->9000-9001/tcp
```

Регистрация коннектора и его статус:

```bash
curl -X POST -H "Content-Type: application/json" --data @connector/accounts.json http://localhost:8083/connectors
curl http://localhost:8083/connectors/accounts-connector/status
```
```
{"name":"accounts-connector","connector":{"state":"RUNNING",...},"tasks":[{"id":0,"state":"RUNNING",...}],"type":"source"}
```

Чтение топика Kafka (`kafka-console-consumer.sh --topic pg.public.accounts --from-beginning`). Получено 7 сообщений. Сокращённо:

| № | op | Что произошло |
|---|---|---|
| 1 | r | снимок: счёт 1, Иванов И., Москва, active |
| 2 | r | снимок: счёт 2, Петрова А., Казань, active |
| 3 | u | счёт 1: адрес Москва → Тверь, Садовая 7 |
| 4 | u | счёт 1: владелец Иванов И. → Сидоров П. |
| 5 | u | счёт 2: статус active → closed |
| 6 | c | вставка счёта 3, Орлов К. |
| 7 | d | удаление счёта 3 (`after` = null, состояние в `before`) |

Изменения в источнике делались командами из `sql/demo_changes.sql` через `docker compose exec source-db psql -U app -d shop`.

### Результат в Trino

```sql
SELECT * FROM lakehouse.dwh.dim_account_scd2 ORDER BY account_id, valid_from;
```
Получено 6 строк (версий):

| account_id | Версия | status | valid_from (UTC) |
|---|---|---|---|
| 1 | Иванов И., Москва | active | 2026-11-28 11:26:36 |
| 1 | Иванов И., Тверь | active | 2026-11-28 11:30:26 |
| 1 | Сидоров П., Тверь | active | 2026-11-28 11:30:41 |
| 2 | Петрова А., Казань | active | 2026-11-28 11:26:36 |
| 2 | Петрова А., Казань | closed | 2026-11-28 11:31:06 |
| 3 | Орлов К., Сочи | active | 2026-11-28 11:31:36 |

Запрос «кто был владельцем счёта 1 на 12:00» (`valid_from <= t AND (valid_to IS NULL OR t < valid_to)`) вернул одну строку: Сидоров П., Тверь, Садовая 7, active. Это текущая версия.

Полная история с границами версий:

```sql
SELECT account_id, status, valid_from, valid_to, is_current
FROM lakehouse.dwh.dim_account_scd2 ORDER BY account_id, valid_from;
```
```
 account_id | status |           valid_from           |            valid_to            | is_current
------------+--------+--------------------------------+--------------------------------+------------
          1 | active | 2026-11-28 11:26:36.441000 UTC | 2026-11-28 11:30:26.123000 UTC | false
          1 | active | 2026-11-28 11:30:26.123000 UTC | 2026-11-28 11:30:41.884000 UTC | false
          1 | active | 2026-11-28 11:30:41.884000 UTC | NULL                           | true
          2 | active | 2026-11-28 11:26:36.443000 UTC | 2026-11-28 11:31:06.777000 UTC | false
          2 | closed | 2026-11-28 11:31:06.777000 UTC | NULL                           | true
          3 | active | 2026-11-28 11:31:36.270000 UTC | 2026-11-28 11:33:26.507000 UTC | false
(6 rows)
```

Что видно из таблицы:
- Версии одного счёта идут встык: `valid_to` предыдущей равен `valid_from` следующей, пересечений и дыр нет.
- У каждого существующего счёта ровно одна текущая версия (`is_current = true`, `valid_to = NULL`).
- Счёт 3 был вставлен и удалён: его единственная версия закрыта временем удаления (11:33:26), новой версии нет. Так удаление отражается в SCD2.
- Время версий совпадает с `ts_ms` событий Debezium, а не со временем работы Spark.

Запросы «кто был владельцем счёта 1 на заданный момент»:

```sql
-- на 11:28:00 UTC
SELECT owner_name, address FROM lakehouse.dwh.dim_account_scd2
WHERE account_id = 1 AND TIMESTAMP '2026-11-28 11:28:00 UTC' >= valid_from
  AND (valid_to IS NULL OR TIMESTAMP '2026-11-28 11:28:00 UTC' < valid_to);

-- на 11:30:30 UTC
SELECT owner_name, address FROM lakehouse.dwh.dim_account_scd2
WHERE account_id = 1 AND TIMESTAMP '2026-11-28 11:30:30 UTC' >= valid_from
  AND (valid_to IS NULL OR TIMESTAMP '2026-11-28 11:30:30 UTC' < valid_to);
```

| Момент (UTC) | Ответ Trino |
|---|---|
| 11:28:00 | Иванов И., Москва, Ленина 1 |
| 11:30:30 | Иванов И., Тверь, Садовая 7 |
| 12:00:00 (текущая версия) | Сидоров П., Тверь, Садовая 7 |

Каждый запрос вернул ровно одну строку, то есть на любой момент действует одна версия. Консоль Trino в контейнере выводит кириллицу как `<D0><98>...` (нет UTF-8), в таблице читается как приведено выше. Это проверено по UTF-8-кодам вывода.

### Что не получилось с первого раза и как решено

| Проблема | Причина | Решение |
|---|---|---|
| `minio/minio` и `minio/mc` не скачиваются (`pull access denied`) | MinIO Inc. убрала свои образы из Docker Hub и quay.io | Заменил на зеркало `netvark/minio:latest`. Образ `minio/mc` убрал: бакет создаётся папкой `minio-data/warehouse`, MinIO считает такую папку бакетом |
| Ошибки `TLS handshake timeout` при загрузке образов | Нестабильная сеть при скачивании | Повторил `docker compose up -d`, образы дозагрузились |
| Порты 5432 и 5433 заняты | На Mac уже работают локальные сервисы на этих портах | Убрал публикацию порта у `source-db`: он нужен только внутри сети Docker (Debezium) и через `docker compose exec` |
| Spark падал с `TABLE_OR_VIEW_NOT_FOUND batch_keys` | В `foreachBatch` DataFrame живёт в клонированной сессии, временное представление не видно в `spark.sql` | Вызов заменён на `df.sparkSession.sql(...)`, контейнер перезапущен |
| В консоли Trino кириллица отображается как `<D0><98>...`, длинные строки обрезаются | У консоли Trino в контейнере нет UTF-8 и включён постраничный вывод | Это только отображение, данные в таблице корректные. Проверил по запросам и версиям |

## 5. Путь данных

| Шаг | Для чего | Результат |
|---|---|---|
| 1. UPDATE/INSERT/DELETE в PostgreSQL | Источник правды, приложение работает как обычно | Запись попадает в WAL |
| 2. Debezium читает WAL | Захват изменений без SELECT по таблице | JSON-событие: `op` (r/c/u/d), `before`, `after`, `ts_ms` |
| 3. Kafka-топик `pg.public.accounts` | Буфер и возможность перечитать поток | Упорядоченный лог из 7 событий |
| 4. Spark Structured Streaming, микробатч 10 с | Для каждого ключа упорядочить события по `ts_ms`, `valid_to` версии = время следующего события (`lead`) | Набор версий строки |
| 5. MERGE + append в Iceberg | Закрыть прежнюю текущую версию (`is_current=false`, `valid_to`), добавить новые; `d` только закрывает версию, новой не создаёт | Таблица `dim_account_scd2` с историей |
| 6. Trino | SQL-доступ аналитиков к истории | Ответ «кто был владельцем на дату» условием по `valid_from`/`valid_to` |

## 6. Выводы

Я собрал цепочку CDC → SCD Type 2 → Lakehouse и увидел, как работают её блоки. Debezium читает журнал PostgreSQL и по каждому изменению отдаёт событие с состоянием до и после, поэтому SELECT-ами источник не нагружается. Kafka хранит эти события, и Spark смог прочитать все 7 с начала даже после того, как первая попытка упала. SCD Type 2 даёт ровно то, что нужно бухгалтерии: версии с интервалами `valid_from`/`valid_to` и ответ на вопрос «кто был владельцем на дату».

Сложнее всего было не само проектирование, а запуск. Образ MinIO пропал из Docker Hub, порты на компьютере оказались заняты, а Spark падал из-за временного представления, которое не видно в сессии батча. Понял, что у `foreachBatch` своя сессия, и что для удалений нужны `REPLICA IDENTITY FULL` и обработка `op=d`.

Ограничения моей реализации: джоб не идемпотентен при повторной обработке одного батча после сбоя (MERGE и append не в одной транзакции); поздние события между батчами не обрабатываются; checkpoint лежит в локальной папке. Что бы улучшил: делать MERGE целиком одним запросом, добавить обработку опоздавших событий по event-time и водяным знакам, заменить JDBC-каталог на Lakekeeper.
