# Pikcha DE Project (Итоговый проект)

## О проекте

Учебный проект по построению аналитического пайплайна для сервиса генерации изображений **«Пикча»**.
Реализована архитектура из критериев приёмки:

```
Python → MongoDB (NoSQL) → Kafka → ClickHouse RAW → ClickHouse Mart → PySpark → S3 (MinIO)
```

## Соответствие критериям приёмки

| Критерий из задания | Как закрыт |
|---|---|
| **1. ETL на PySpark, логика хотя бы по 10 полям из 30** | `src/spark_etl.py` — PySpark-джоба обрабатывает **12 полей** из 30 (`event_time`, `status`, `generation_time_sec`, `tokens_spent`, `prompt_text`, `style`, `plan_type`, `country`, `device_type`, `width`, `height`, `payment_id`, `event_id`). Полный код — в этом репозитории. |
| **2. Файл формируется и загружается в S3 (MinIO)** | PySpark пишет Parquet и CSV в `s3a://pikcha-bucket/processed/`. Файлы видны в веб-консоли MinIO: http://localhost:9001 (логин/пароль `minioadmin`). |
| **Архитектура** | Все компоненты поднимаются через `docker-compose.yml`: MongoDB, Kafka (KRaft), ClickHouse, MinIO, PySpark (в контейнере `app`). |

## Структура проекта

```
pikcha-de-project/
├── .dockerignore
├── .env                      # ваши параметры окружения
├── .env.example              # шаблон
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md
├── jars/                     # локальные JAR-файлы для PySpark
│   └── clickhouse-jdbc-0.6.3-all.jar
├── output/                   # результат работы пайплайна (маунт ./output:/app/output)
│   ├── minio_files.txt       # листинг объектов в MinIO
│   ├── minio_report.json     # JSON-отчёт о содержимом бакета
│   └── part-*.csv            # скачанный CSV из processed/events_csv/
├── sql/
│   ├── 01_clickhouse_raw.sql
│   └── 02_clickhouse_mart.sql
├── scripts/
│   └── entrypoint.sh
├── src/
│   ├── __init__.py
│   ├── config.py             # чтение .env
│   ├── schema.py             # описание 30 полей
│   ├── generator.py          # Python → MongoDB (30 полей, шаблонные промпты)
│   ├── mongo_to_kafka.py     # MongoDB → Kafka (с очисткой топика перед прогоном)
│   ├── kafka_to_clickhouse.py# Kafka → ClickHouse RAW
│   ├── clickhouse_mart.py    # ClickHouse RAW → Mart (SQL-трансформации)
│   ├── spark_etl.py          # PySpark: Mart → S3 MinIO (12 полей из 30)
│   ├── export_report.py      # экспорт листинга MinIO + скачивание CSV в /app/output
│   └── run_pipeline.py       # ручной запуск всего пайплайна
└── tests/
    └── test_schema.py
```

## Файл `.env`

Файл должен лежать в корне проекта рядом с `docker-compose.yml`. Перечислите в нём переменные (значения подберите под свою среду):

- `MONGO_HOST`, `MONGO_PORT`, `MONGO_DB`
- `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC`
- `CH_HOST`, `CH_PORT`, `CH_USER`, `CH_PASSWORD`, `CH_DB`
- `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKET`
- `GENERATE_USERS`, `GENERATE_EVENTS_PER_USER`, `GENERATE_DAYS`

`docker compose` автоматически читает `.env` из корня проекта и подставляет значения в `docker-compose.yml` и в контейнер `app`.

---

## Папка `jars/` и `clickhouse-jdbc-0.6.3-all.jar`

### Зачем она нужна

PySpark-джоба (`src/spark_etl.py`) читает данные из ClickHouse по **JDBC**. Для этого ей нужны:

1. **JDBC-драйвер ClickHouse** — `clickhouse-jdbc-0.6.3-all.jar` (с classifier `all`).
2. **Hadoop-библиотеки для S3** — `hadoop-aws:3.3.4` и `aws-java-sdk-bundle:1.12.262`.

Hadoop-библиотеки тянутся Spark'ом из Maven автоматически через `spark.jars.packages` (при первом старте Spark скачивает ~275 МБ, дальше кешируются в контейнере).

А вот **`clickhouse-jdbc` требует classifier `:all`** (чтобы внутри были все нужные классы, включая `httpclient5`). Параметр `spark.jars.packages` **classifier не поддерживает** — Spark падает на этапе инициализации с ошибкой:

```
java.lang.IllegalArgumentException: Provided Maven Coordinates must be in the form 'groupId:artifactId:version'.
The coordinate provided is: com.clickhouse:clickhouse-jdbc:0.6.3:all
```

Поэтому `clickhouse-jdbc-0.6.3-all.jar` **кладётся в папку `jars/` локально** и подключается к Spark через `spark.jars` (указывает путь к файлу, а не координаты Maven).

### Что должно быть в папке `jars/`

Ровно один файл:

```
jars/
└── clickhouse-jdbc-0.6.3-all.jar
```

### Как скачать JAR

**Windows (PowerShell):**

```powershell
New-Item -ItemType Directory -Force -Path jars | Out-Null
Invoke-WebRequest `
  -Uri "https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.6.3/clickhouse-jdbc-0.6.3-all.jar" `
  -OutFile "jars\clickhouse-jdbc-0.6.3-all.jar"
```

**Linux / macOS / Git Bash:**

```bash
mkdir -p jars
curl -L -o jars/clickhouse-jdbc-0.6.3-all.jar \
  https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.6.3/clickhouse-jdbc-0.6.3-all.jar
```

Проверить, что файл на месте:

```powershell
Get-Item jars\clickhouse-jdbc-0.6.3-all.jar | Select-Object Name, Length
```

Ожидаемо: файл ~12 МБ.

### Как он попадает в Docker-образ

В `Dockerfile` есть строка:

```dockerfile
COPY jars/ /app/jars/
```

Она копирует папку `jars/` в `/app/jars/` внутри образа. `src/spark_etl.py` читает путь из переменной `CLICKHOUSE_JAR` (по умолчанию `/app/jars/clickhouse-jdbc-0.6.3-all.jar`):

```python
CLICKHOUSE_JAR = os.getenv("CLICKHOUSE_JAR", "/app/jars/clickhouse-jdbc-0.6.3-all.jar")
...
.config("spark.jars", CLICKHOUSE_JAR)
```

### ⚠️ `.dockerignore` НЕ должен исключать `jars/`

Если в `.dockerignore` есть строки `jars` или `*.jar` — папка не попадёт в build context, и сборка упадёт с ошибкой:

```
failed to solve: failed to compute cache key: ... "/jars": not found
```

Убедитесь, что `.dockerignore` выглядит так (без `jars` и `*.jar`):

```text
.git
.venv
__pycache__
*.pyc
.env
output
.pytest_cache
```

### Альтернатива — скачивать JAR в `Dockerfile` (без локальной папки)

Если не хотите держать папку `jars/` в проекте — можно качать JAR прямо при сборке образа. В `Dockerfile` вместо `COPY jars/ /app/jars/`:

```dockerfile
RUN mkdir -p /app/jars && \
    curl -fsSL -o /app/jars/clickhouse-jdbc-0.6.3-all.jar \
    https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.6.3/clickhouse-jdbc-0.6.3-all.jar && \
    ls -lh /app/jars/
```

Плюсы: не зависите от `.dockerignore` и наличия папки. Минус: при пересборке с `--no-cache` JAR скачивается заново (~12 МБ, несколько секунд).

---

## Запуск через Docker (пошагово)

### Шаг 1. Создайте `.env`

В корне проекта должен лежать `.env` с перечисленными выше переменными.

### Шаг 2. Скачайте `clickhouse-jdbc-0.6.3-all.jar` в `jars/`

См. раздел выше. Убедитесь, что файл на месте: `dir jars`.

### Шаг 3. Проверьте `.dockerignore`

В нём не должно быть `jars` и `*.jar`.

### Шаг 4. (Опционально) Очистите старые контейнеры

```powershell
docker compose down -v
```

### Шаг 5. Соберите и запустите

```powershell
docker compose up --build
```

Что произойдёт автоматически:

1. Поднимутся `mongo`, `kafka`, `clickhouse`, `minio` и пройдут healthcheck.
2. `app` дождётся их готовности и выполнит `entrypoint.sh`:
   - `[1/6]` сгенерирует 30-польные события → MongoDB;
   - `[2/6]` отправит их из MongoDB → Kafka (с предварительной очисткой топика);
   - `[3/6]` загрузит из Kafka → ClickHouse `pikcha.raw_events`;
   - `[4/6]` трансформирует `raw_events` → `pikcha.mart_events` (SQL);
   - `[5/6]` PySpark прочитает `mart_events`, обработает 12 полей и запишет Parquet/CSV в `s3a://pikcha-bucket/processed/`;
   - `[6/6]` экспортирует листинг MinIO и скачает CSV в `./output/`.
3. Контейнер `app` останется работать (`tail -f /dev/null`).

> ⚠️ **Первый запуск PySpark долгий.** Spark скачивает `hadoop-aws` и `aws-java-sdk-bundle` из Maven (~275 МБ). Может занять 30–60 секунд. Последующие запуски быстрые (кешируются в контейнере).

---

## Проверка результатов по критериям приёмки

Ниже — конкретные команды и ожидаемые результаты, по которым можно подтвердить выполнение каждого критерия.

### Проверка 1. ETL на PySpark — 12 полей из 30

#### 1.1. Код в репозитории

Откройте `src/spark_etl.py` — в блоке `# ============ ТРАНСФОРМАЦИИ (12 полей из 30) ============` перечислены 12 обработанных полей:

| # | Исходное поле | Результат в CSV |
|---|---|---|
| 1 | `event_time` | `event_time_ts`, `event_date`, `event_hour` |
| 2 | `status` | `status_norm`, `is_success` |
| 3 | `generation_time_sec` | `generation_time_clean`, `generation_time_bucket` |
| 4 | `tokens_spent` | `tokens_clean` |
| 5 | `prompt_text` | `prompt_clean`, `prompt_len` |
| 6 | `style` | `style_norm` |
| 7 | `plan_type` | `plan_norm` |
| 8 | `country` | `country_norm` |
| 9 | `device_type` | `device_norm` |
| 10 | `width`, `height` | `megapixels` |
| 11 | `payment_id` | `is_paid` |
| 12 | `event_id` | `dropDuplicates` |

#### 1.2. Проверка по CSV (главный артефакт)

CSV из MinIO скачивается в `./output/part-*.csv`. В заголовке должно быть **45 колонок** = 30 исходных + 15 производных от PySpark.

Открыть локальный CSV (Git Bash):

```bash
ls -la output/
head -1 output/part-*.csv | tr ',' '\n' | nl
```

В списке колонок должны быть **все 15 производных полей**:

```
event_time_ts
event_date
event_hour
status_norm
is_success
generation_time_clean
generation_time_bucket
tokens_clean
prompt_clean
prompt_len
style_norm
plan_norm
country_norm
device_norm
megapixels
is_paid
```

> ⚠️ **Важно:** этих 15 полей **нет** в ClickHouse (`pikcha.mart_events`). Они считаются в памяти PySpark и появляются только в файле, который PySpark пишет в MinIO (`s3a://pikcha-bucket/processed/events_csv/`). Поэтому если вы выполните запрос к ClickHouse с `prompt_len` — получите ошибку `Unknown expression identifier 'prompt_len'`. Это **нормально** и подтверждает, что трансформация происходит именно на этапе PySpark, как требует критерий №1.

#### 1.3. Проверка в ClickHouse (исходные 30 полей + SQL-трансформации)

В ClickHouse `pikcha.mart_events` хранятся 30 исходных полей после SQL-трансформации (`clickhouse_mart.py`). Проверить, что `prompt_length` (исходное поле) совпадает с длиной текста в символах:

```bash
docker compose exec clickhouse clickhouse-client -q "
  SELECT prompt_length, length(prompt_text) AS ch_len, prompt_text
  FROM pikcha.mart_events
  LIMIT 3
  FORMAT Vertical
"
```

Ожидаемо: `prompt_length == ch_len` (байтовая и символьная длина совпадают).


### Проверка 2. Файл сформирован и загружен в S3 (MinIO)

#### 2.1. Веб-консоль MinIO (скриншот)

Откройте http://localhost:9001 → логин `minioadmin`, пароль `minioadmin` → бакет `pikcha-bucket`.

В бакете должны быть две папки:

- `processed/events_parquet/` — содержит `_SUCCESS` и `part-00000-...parquet`
- `processed/events_csv/` — содержит `_SUCCESS` и `part-00000-...csv`

#### 2.2. Проверка через CLI (опционально)

Список всех объектов в бакете:

```bash
docker compose exec minio ls -la /data/pikcha-bucket/processed/events_csv/
docker compose exec minio ls -la /data/pikcha-bucket/processed/events_parquet/
```

#### 2.3. Локальные файлы в `./output/` (маунт из контейнера)

```bash
ls -la output/
```

Ожидаемо:

```
minio_files.txt                                    # листинг объектов
minio_report.json                                  # JSON-отчёт
part-00000-<uuid>-c000.csv                         # скачанный CSV
```

Содержимое `minio_files.txt`:

```bash
cat output/minio_files.txt
```

Должны быть строки с `processed/events_csv/part-*.csv` и `processed/events_parquet/part-*.parquet` и их размерами.

---

### Проверка 3. Архитектура: Python → MongoDB → Kafka → ClickHouse RAW → Mart → PySpark → S3

#### 3.1. MongoDB

```bash
docker compose exec mongo mongosh --quiet --eval "db.getSiblingDB('pikcha').events_raw.countDocuments()"
```

Ожидаемо: число событий (например, `594`).

#### 3.2. ClickHouse RAW

```bash
docker compose exec clickhouse clickhouse-client -q "SELECT count() FROM pikcha.raw_events"
```

Ожидаемо: столько же строк, сколько в MongoDB.

#### 3.3. ClickHouse Mart

```bash
docker compose exec clickhouse clickhouse-client -q "SELECT count() FROM pikcha.mart_events"
```

Ожидаемо: столько же строк (SQL-трансформация не меняет количество).

#### 3.4. Логи пайплайна

```bash
docker compose logs app
```

Ожидаемые ключевые строки:

```
[generator] Записано N событий в MongoDB pikcha.events_raw
[generator] Все 30 полей присутствуют
[mongo_to_kafka] Топик 'pikcha_events_raw' удалён (будет создан заново)
[mongo_to_kafka] Отправлено N событий в Kafka топик 'pikcha_events_raw'
[kafka_to_clickhouse] Вставлено N строк в pikcha.raw_events
[clickhouse_mart] mart_events содержит N строк
[spark_etl] Используем локальный JAR: /app/jars/clickhouse-jdbc-0.6.3-all.jar
[spark_etl] Загружено строк из ClickHouse: N
[spark_etl] Готово. Обработано строк: N
[spark_etl] Файлы в MinIO: s3://pikcha-bucket/processed/
[export_report] Листинг: /app/output/minio_files.txt
[export_report] JSON-отчёт: /app/output/minio_report.json
PIPELINE FINISHED SUCCESSFULLY
```

#### 3.5. Проверка, что производные поля PySpark попали в CSV

Так как в ClickHouse этих полей нет (они появляются только в PySpark → S3), проверять их надо по CSV:

```bash
# Заголовок и первая строка CSV
head -2 output/part-*.csv
```

В первой строке (заголовке) должны быть все 45 колонок, включая `is_success`, `megapixels`, `is_paid`, `prompt_len`, `generation_time_bucket` и т.д. Во второй строке — заполненные значения для этих полей (`1`/`0`, числа, `0-5s`/`5-15s`/...).

---

### Проверка 4. (Опционально) Повторный прогон без пересборки

```bash
docker compose exec app python -m src.run_pipeline
```

Пайплайн выполнится заново: генератор пересоздаст коллекцию в MongoDB, `mongo_to_kafka` очистит и заново наполнит Kafka-топик, дальше всё пройдёт до MinIO и `output/`. Новые CSV/JSON перезапишут старые (PySpark пишет с `mode("overwrite")`, `export_report` перезаписывает файлы в `/app/output/`).

---

### Проверка 5. Автотесты

```bash
pytest tests/
```

Тест `tests/test_schema.py` проверяет, что полей ровно 30 и они уникальны.

## Обработанные 12 полей из 30 (для критерия №1)

Файл: `src/spark_etl.py`

| # | Исходное поле | Результат (только в CSV/Parquet) |
|---|---|---|
| 1 | `event_time` | `event_time_ts`, `event_date`, `event_hour` |
| 2 | `status` | `status_norm`, `is_success` |
| 3 | `generation_time_sec` | `generation_time_clean`, `generation_time_bucket` |
| 4 | `tokens_spent` | `tokens_clean` |
| 5 | `prompt_text` | `prompt_clean`, `prompt_len` |
| 6 | `style` | `style_norm` |
| 7 | `plan_type` | `plan_norm` |
| 8 | `country` | `country_norm` |
| 9 | `device_type` | `device_norm` |
| 10 | `width`, `height` | `megapixels` |
| 11 | `payment_id` | `is_paid` |
| 12 | `event_id` | `dropDuplicates` |

> ⚠️ Эти 15 производных колонок существуют **только** в файле, который PySpark пишет в MinIO (`s3a://pikcha-bucket/processed/events_csv/` и `output/part-*.csv`). В ClickHouse `pikcha.mart_events` их нет — там лежат 30 исходных полей.

## Возможные проблемы и решения

**PySpark долго стартует при первом запуске.**
Первый запуск `spark.jars.packages` скачивает JAR-зависимости из Maven Central (~275 МБ). Если сеть медленная — может занять несколько минут. Последующие запуски идут быстро (JAR кешируются в контейнере).

**Ошибка `failed to solve: ... "/jars": not found`.**
Папка `jars` не попала в build context. Проверьте `.dockerignore` — там не должно быть строк `jars` и `*.jar`. Также убедитесь, что папка `jars/` лежит в корне проекта рядом с `Dockerfile`.

**Ошибка `Provided Maven Coordinates must be in the form 'groupId:artifactId:version'. The coordinate provided is: com.clickhouse:clickhouse-jdbc:0.6.3:all`.**
Вы пытаетесь передать classifier `:all` через `spark.jars.packages` — Spark такое не поддерживает. Убедитесь, что `src/spark_etl.py` использует `spark.jars` (а не `spark.jars.packages`) для ClickHouse JDBC, и что `clickhouse-jdbc-0.6.3-all.jar` лежит в `/app/jars/`.

**Ошибка `NoClassDefFoundError: org/apache/hc/client5/...`.**
Маловероятно, но если встретится — скачайте `httpclient5` и добавьте в `spark.jars`:
```powershell
Invoke-WebRequest `
  -Uri "https://repo1.maven.org/maven2/org/apache/httpcomponents/client5/httpclient5/5.2.3/httpclient5-5.2.3.jar" `
  -OutFile "jars\httpclient5-5.2.3.jar"
```
И в `src/spark_etl.py`:
```python
CLICKHOUSE_JAR = os.getenv("CLICKHOUSE_JAR", "/app/jars/clickhouse-jdbc-0.6.3-all.jar")
HTTPCLIENT5_JAR = os.getenv("HTTPCLIENT5_JAR", "/app/jars/httpclient5-5.2.3.jar")
...
.config("spark.jars", f"{CLICKHOUSE_JAR},{HTTPCLIENT5_JAR}")
```

**MinIO: `AccessDenied` при записи.**
Проверьте `S3_ACCESS_KEY` / `S3_SECRET_KEY` в `.env` — должны совпадать с `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` в `docker-compose.yml`.

**ClickHouse: пустой `mart_events`.**
Проверьте, что в `raw_events` есть строки: `SELECT count() FROM pikcha.raw_events`. Если нет — смотрите логи `kafka_to_clickhouse`.

**В CSV смешаны старые русские промпты и новые английские.**
В Kafka накопились сообщения от прошлых запусков. `mongo_to_kafka.py` теперь очищает топик перед отправкой (через `KafkaAdminClient.delete_topics`), но уже накопленные данные в контейнере Kafka остаются, пока контейнер не пересоздан. Выполните:
```powershell
docker compose down
docker compose up --build
```

**Ошибка `Unknown expression identifier 'prompt_len'` при запросе к ClickHouse.**
Это нормально: `prompt_len` — производное поле PySpark, его нет в `mart_events` (там только 30 исходных полей). Смотреть его нужно в CSV/Parquet в MinIO или в `output/part-*.csv`. В ClickHouse для проверки длины используйте `length(prompt_text)`.

**`pikcha_app` в статусе `Exited`.**
Проверьте `scripts/entrypoint.sh` — в конце должна быть строка `tail -f /dev/null`, иначе контейнер завершится после `PIPELINE FINISHED SUCCESSFULLY`. Пересоздайте: `docker compose up --build --force-recreate`.