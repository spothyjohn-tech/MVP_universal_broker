# CQRS Highload Broker (1C + Go + RabbitMQ + PostgreSQL + ClickHouse)

> **Описание:** Микросервисная система (CQRS) для асинхронной выгрузки данных из 1С, снятия нагрузки с ERP-систем и обеспечения быстрого чтения аналитики.
> 
> **Бизнес-эффект:** Исключает зависания и блокировки в учетных системах при массовой выгрузке. 1С моментально сбрасывает данные в RabbitMQ, а Go-воркеры пакетно и безопасно распределяют их по базам данных.

---


## Архитектура и поток данных

```text
[ 1С:УТ (Расширение) ]
         │  (HTTP / AMQP JSON события)
         ▼
[ RabbitMQ (Exchange + Queues + DLQ) ]
         │
         ├──► [ Writer Service (Go) ] ──► PostgreSQL (Актуальные остатки / OLTP)
         │                            └──► ClickHouse (История движений / OLAP)
         │
         └──► [ Reader Service (Go) ] ◄── HTTP API / Debug & Admin UI (:9090)
```

### Какую проблему решает проект?
* **Боль:** При выгрузке логов продаж из 1С её база данных «задыхается» от блокировок, а аналитики не могут быстро построить отчеты из-за конкуренции за ресурсы.
* **Решение:** 
  1. Расширение 1С отправляет события в RabbitMQ.
  2. **Writer-сервис** накапливает сообщения в памяти и пишет их пачками в ClickHouse (история) и PostgreSQL (актуальный баланс).
  3. **Reader-сервис** изолированно обрабатывает запросы на чтение, не блокируя пайплайн записи.
  4. **Admin Panel** (встроена в Reader) позволяет мониторить инфраструктуру и проводить нагрузочные тесты.

---

## Стек технологий
* **Language:** Go 1.22+
* **Message Broker:** RabbitMQ (AMQP 0.9.1)
* **Databases:** PostgreSQL (`pgx/v5`), ClickHouse (`clickhouse-go/v2` Native Protocol)
* **Serialization & Memory:** `bytedance/sonic`, `sync.Pool`
* **Frontend (Admin/Debug):** HTML5, Tailwind CSS, Vanilla JS
* **Config:** `cleanenv`

## Структура проекта
```text
├── 1C_РасширениеПодУТ/   # Модуль расширения для 1С (отправка событий в брокер)
├── deployments/          # Инфраструктура: docker-compose.yml, SQL-миграции таблиц
├── Writer/               # Сервис записи (Command): собственный go.mod и cmd/main.go
└── Reader/               # Сервис чтения + Debug UI (Query): собственный go.mod, cmd/main.go
```

## Ключевые метрики и Highload-принципы

| Сервис | Метрика | Значение | Технология / Подход |
| :--- | :--- | :--- | :--- |
| **Writer** | Пропускная способность | **~122 000 записей/сек** | `sync.Pool` + `sonic` JSON |
| **Writer** | Запись в PostgreSQL | **20 000+ строк/батч** | Идемпотентный UPSERT через `unnest()` |
| **Writer** | Запись в ClickHouse | **100 000 строк/батч** | Сжатый бинарный стриминг `PrepareBatch` |
| **Reader** | Обработка батча | **~9,9 мкс/op** | Оптимизированная оркестрация воркера |
| **Reader** | Аллокации памяти | **228 allocs/op** | Снижение нагрузки на Garbage Collector |

### Фундаментальные инженерные решения:
1. **Накопительный батчинг:** Сообщения собираются в пачки по достижении лимита (`BATCH_SIZE`) или по таймеру (`BATCH_TIMEOUT`) — в зависимости от того, что наступит раньше.
2. **Гарантия доставки (At-Least-Once):** Ручное пакетное подтверждение (`Ack` с флагом `multiple = true`). Сообщения удаляются из RabbitMQ только после успешного коммита транзакции в БД.
3. **Защита от гонки данных (Out-of-Order):** В PostgreSQL встроена проверка `EXCLUDED.updated_at > stock_tables.updated_at`. Запоздавшие пакеты из 1С не перезапишут более свежий остаток.
4. **Изоляция сбоев (DLQ):** Невалидный JSON или неизвестный `action` отправляются в Dead Letter Queue (`Nack` без `requeue`), не останавливая основной поток.
5. **Graceful Shutdown:** При получении `SIGINT`/`SIGTERM` воркеры прекращают чтение новых сообщений из брокера, дожидаются завершения записи активных батчей и корректно закрывают пулы соединений с БД.

---

## Запуск проекта

### 1. Поднятие инфраструктуры
Перейдите в папку `deployments` и запустите брокер и базы данных:
```bash
cd deployments
docker-compose up -d
```

### 2. Настройка окружения
В директориях `Writer/` и `Reader/` создайте файл `.env` (можно скопировать шаблон ниже):
```env
APP_ENV=development

# Batching
BATCH_SIZE=1000
BATCH_TIMEOUT=500ms

# ClickHouse
CLICKHOUSE_HOST=localhost
CLICKHOUSE_PORT=9000
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=
CLICKHOUSE_DB=default
CLICKHOUSE_TIMEOUT=30s

# RabbitMQ
RABBITMQ_HOST=localhost
RABBITMQ_PORT=5672
RABBITMQ_USER=guest
RABBITMQ_PASSWORD=guest
RABBITMQ_VHOST=/

# PostgreSQL
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_USER=postgres
POSTGRES_PASSWORD=123
POSTGRES_DB=test
POSTGRES_SSLMODE=disable
POSTGRES_TIMEOUT=5s
```

### 3. Запуск микросервисов
Так как `Writer` и `Reader` являются независимыми Go-модулями, запуск выполняется из их корневых папок:

```bash
# Терминал 1 — Сервис записи (Command)
cd Writer
go run cmd/main.go
```

```bash
# Терминал 2 — Сервис чтения и панель мониторинга (Query)
cd Reader
go run cmd/main.go
```

### 4. Панель администратора (Debug & Smoke-Test UI)
После запуска `Reader` откройте в браузере: `http://localhost:9090`
* **Инфраструктура:** Real-time статус соединений с RabbitMQ, PostgreSQL и ClickHouse.
* **Нагрузочный тест:** Генерация и отправка 100 тестовых движений в очередь `Writer` для сквозной проверки пайплайна.
* **Мониторинг данных:** Просмотр 15 последних актуальных записей из PostgreSQL.
