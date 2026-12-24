# CDR Processor — обработчик звонков (real-time charging)

Учебный MVP-проект, демонстрирующий обработку CDR-событий (Call Detail Record) в реальном времени:
приём звонков из Kafka, тарификация по тарифу из PostgreSQL, атомарное списание с баланса в Redis
(горячий кэш, замена Tarantool в MVP), асинхронная репликация в PostgreSQL и публикация события
блокировки услуг при выходе в overdraft.

## Что делает

1. **Принимает CDR-события из Kafka** (топик `cdr-events`). Генератор случайных звонков включается
   флагом `APP_GENERATOR_ENABLED=true` и пишет события в тот же топик.
2. **Считает стоимость по тарифу.** Тарифы хранятся в PostgreSQL (таблица `tariff`) и кэшируются
   в памяти приложения. Расчёт — в копейках, с округлением до копейки и посекундной тарификацией
   с настраиваемым инкрементом (по умолчанию 60 секунд).
3. **Списывает с лицевого счёта в Redis** атомарным Lua-скриптом. Баланс хранится в копейках,
   ключ `cdr:balance:<subscriberId>`. Скрипт проверяет допустимый overdraft и увеличивает глобальный
   счётчик операций `cdr:balance-seq` — он нужен для корректного порядка репликации. Результат
   списания на 24 часа сохраняется в `cdr:event-result:<eventId>`, чтобы повторная обработка после
   ошибки публикации не списала деньги дважды. После успешной обработки ставится маркер
   `cdr:event-done:<eventId>` (TTL 24 ч); он лишь ускоряет пропуск дублей, а защиту от двойного
   списания обеспечивает атомарный результат Lua.
4. **Асинхронно реплицирует в PostgreSQL**: `call_record` (история звонков), `ledger_entry`
   (проводки), актуализация `account.balance_minor`. Запись идемпотентна (`event_id` unique,
   `INSERT ... ON CONFLICT DO NOTHING`), обновление баланса применяется только при более новом
   `seq_no`, чтобы «опоздавшая» асинхронная запись не откатила баланс.
5. **При overdraft/недостатке средств публикует событие в Kafka** в топик `block-services`
   (`ServiceBlockEvent` с причиной `OVERDRAFT` или `INSUFFICIENT_FUNDS`).
6. **Предоставляет REST API** для тарифов, счетов, баланса, пополнения и истории звонков.
7. **Отдаёт метрики/health** через Spring Boot Actuator.

## Стек

- Java 21, Maven
- Spring Boot 4.2 (Spring Framework 7, Spring Kafka 4)
- Spring Kafka (producer/consumer), Kafka 3.9 (KRaft, без ZooKeeper)
- PostgreSQL 16 + Spring Data JPA + Hibernate + Flyway
- Redis 7 (Spring Data Redis, Lettuce) — горячий кэш балансов
- Testcontainers 2.0 (PostgreSQL, Redis, Kafka) для интеграционных тестов
- JUnit 6, Mockito, AssertJ, Awaitility
- JaCoCo (порог покрытия 50% в профиле `ci`)
- Docker Compose, GitHub Actions

## Архитектура

```
                 ┌──────────────────────────────┐
   генератор     │            Kafka             │
  CdrEvent ─────▶│  cdr-events   block-services │◀──── ServiceBlockEvent
                 │  cdr-events.DLT              │
                 └──────────────┬───────────────┘
                                │ CdrEvent (JSON)
                                ▼
                 ┌──────────────────────────────┐
                 │        CdrEventConsumer      │
                 │  идемпотентность (Redis SETNX)│
                 └──────────────┬───────────────┘
                                ▼
      ┌─────────────────────────────────────────────────┐
      │              CdrProcessingService               │
      │  TariffService (Postgres + in-memory cache)     │
      │  ChargeCalculator (billed seconds, amount)      │
      │  RedisBalanceStore (Redis + Lua, overdraft)     │
      └───────────┬───────────────────────┬─────────────┘
                  │                       │
                  ▼                       ▼
          Redis balance                 PostgreSQL (async)
          cdr:balance:<subscriberId>    call_record, ledger_entry,
          cdr:balance-seq               account.balance_minor
```

### Модель данных

| Таблица | Назначение |
|---|---|
| `tariff` | тарифы: цена за минуту в копейках, инкремент тарификации, валюта, активность |
| `account` | лицевой счёт (долговременный снапшот баланса), глобальный `last_seq` для защиты от отката. При потере Redis-счётчика на холодном пути списания он восстанавливается как `MAX(last_seq)` по всем счетам (частичная защита, см. «Ограничения MVP») |
| `call_record` | обработанные CDR: длительность, списанная сумма, статус, баланс после |
| `ledger_entry` | проводки: `CHARGE` (0 при отказе), `TOP_UP` |

Статусы звонка: `CHARGED`, `CHARGED_OVERDRAFT`, `REJECTED_INSUFFICIENT_FUNDS`.

Если CDR приходит по неизвестному `subscriberId`, для него автоматически создаётся нулевой счёт
в PostgreSQL (и инициализируется баланс в Redis): звонок либо уходит в допустимый overdraft, либо
отклоняется, но `GET /api/accounts/{id}` и последующий `top-up` работают согласованно.

Поддерживается только валюта `RUB` (проверяется DTO и CHECK-ограничением в БД). Длительность звонка
ограничена `86400` секундами, шаг тарификации — `3600` секундами, цена и баланс — диапазоном точных
целых Lua (`±(2^53−1)` копеек).

### Семантика overdraft

- `app.billing.overdraft-limit-minor` (по умолчанию `5000`, т.е. 50 ₽) — допустимый отрицательный баланс.
- Если после списания баланс `>= 0` — `CHARGED`, блокировка не публикуется.
- Если баланс стал отрицательным, но не ниже `-overdraft-limit` — `CHARGED_OVERDRAFT`, публикуется
  `block-services` с причиной `OVERDRAFT`.
- Если баланс ушёл бы ниже лимита — списание не выполняется, статус `REJECTED_INSUFFICIENT_FUNDS`,
  публикуется `block-services` с причиной `INSUFFICIENT_FUNDS`.

## Быстрый запуск (весь стек одной командой)

Требования: Docker Desktop / Docker Engine с Compose v2.

```bash
docker compose up --build
```

Поднимаются:

| Сервис | Адрес | Учётные данные |
|---|---|---|
| Приложение | http://localhost:8081 | — |
| REST API | http://localhost:8081/api | — |
| Actuator health | http://localhost:8081/actuator/health | — |
| PostgreSQL | localhost:5433 | `cdr` / `cdr` / БД `cdr` |
| Redis | localhost:6380 | без пароля |
| Kafka (внешний listener) | localhost:29093 | PLAINTEXT |
| Kafka UI | http://localhost:8091 | — |

> Хостовые порты сдвинуты (5433, 6380, 29093, 8081, 8091), чтобы не конфликтовать с локальным
> PostgreSQL/Kafka, которые часто уже занимают стандартные 5432/6379/29092/8080. Все хостовые порты
> опубликованы только на `127.0.0.1`. Внутри Docker-сети приложение по-прежнему использует стандартные
> порты сервисов. Данные PostgreSQL, Redis и Kafka хранятся в именованных volume'ах.

В compose включён генератор (`APP_GENERATOR_ENABLED=true`): каждые 2 секунды создаётся случайный звонок
для одного из демо-абонентов. Демо-счета (`79001112233`, `79002223344`, `79003334455`) создаются
миграцией с балансом 1000 ₽.

Проверка:

```bash
curl http://localhost:8081/actuator/health
curl http://localhost:8081/api/accounts/79001112233
curl "http://localhost:8081/api/calls?subscriberId=79001112233&limit=10"
```

Kafka UI: http://localhost:8091 — топики `cdr-events`, `block-services`, `cdr-events.DLT` (DLT для
нечитаемых CDR и неизвестных тарифов).

Остановка:

```bash
docker compose down          # сохранить данные
docker compose down -v       # удалить данные Postgres/Redis/Kafka (все volume'ы)
```

## Локальный запуск без Docker (только приложение)

Инфраструктура:

```bash
docker compose up -d postgres redis kafka
```

Приложение (JDK 21):

```bash
# Windows PowerShell
$env:JAVA_HOME = "C:\Users\<user>\.jdks\jdk21.0.6_7"
.\mvnw.cmd spring-boot:run
```

```bash
# Linux/macOS
JAVA_HOME=/path/to/jdk-21 ./mvnw spring-boot:run
```

Генератор по умолчанию выключен. Включить:

```bash
APP_GENERATOR_ENABLED=true ./mvnw spring-boot:run
```

## REST API

Все суммы — в копейках (`long`), валюта — `RUB`.

### Тарифы

```http
GET  /api/tariffs
GET  /api/tariffs/{code}
POST /api/tariffs
Content-Type: application/json

{
  "code": "PREMIUM",
  "name": "Премиум",
  "pricePerMinuteMinor": 700,
  "billingIncrementSeconds": 60,
  "currency": "RUB",
  "active": true
}
```

`currency` принимается только `RUB`; `billingIncrementSeconds` — от 1 до 3600; `code` — до 32 символов.

### Счета и баланс

```http
POST /api/accounts
Content-Type: application/json

{ "subscriberId": "79009990000", "initialBalanceMinor": 50000 }
```

```http
GET  /api/accounts/79009990000
POST /api/accounts/79009990000/top-up
Content-Type: application/json

{ "amountMinor": 10000 }
```

Ответ баланса:

```json
{
  "subscriberId": "79009990000",
  "balanceMinor": 50000
}
```

> `POST /api/accounts` не пополняет счёт, а **перезаписывает** его начальным балансом (insert или
> reset в Redis + снапшот в PostgreSQL). Для пополнения используйте `/top-up`.

### История звонков

```http
GET /api/calls?subscriberId=79001112233&limit=50
```

`limit` — от 1 до 100, по умолчанию 50; применяется и с `subscriberId`, и без него (без фильтра —
последние звонки всех абонентов). Ответ — массив `call_record` с полями `id`, `eventId`, `subscriberId`,
`callerNumber`, `calleeNumber`, `startedAt`, `durationSeconds`, `billedSeconds`, `tariffCode`,
`amountMinor`, `balanceAfterMinor`, `status`, `createdAt`.

### Отправка CDR вручную

```bash
# пример через kafka console producer внутри контейнера
docker exec -it cdr-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic cdr-events
```

Сообщение:

```json
{"eventId":"3f1c1e7e-8f4f-4a8e-9c2a-1d2b3c4d5e6f","subscriberId":"79001112233","callerNumber":"79005556677","calleeNumber":"79008889900","startedAt":"2026-01-01T10:00:00Z","durationSeconds":125}
```

## Конфигурация

| Переменная | По умолчанию | Описание |
|---|---|---|
| `SPRING_DATASOURCE_URL` | `jdbc:postgresql://localhost:5433/cdr` | JDBC URL PostgreSQL |
| `SPRING_DATASOURCE_USERNAME` / `PASSWORD` | `cdr` / `cdr` | доступ к БД |
| `SPRING_DATA_REDIS_HOST` / `PORT` | `localhost` / `6380` | Redis |
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `localhost:29093` | Kafka |
| `APP_BILLING_OVERDRAFT_LIMIT_MINOR` | `5000` | допустимый overdraft, копейки |
| `APP_GENERATOR_ENABLED` | `false` | включить генератор звонков |
| `APP_GENERATOR_INTERVAL_MS` | `2000` | период генерации |
| `APP_GENERATOR_SUBSCRIBERS` | демо-номера | список абонентов генератора (через запятую) |

## Тесты

```bash
# unit-тесты (без Docker)
.\mvnw.cmd test

# полный прогон: unit + интеграционные Testcontainers + JaCoCo check (нужен Docker)
.\mvnw.cmd -Pci verify
```

Интеграционные тесты поднимают PostgreSQL 16, Redis 7 и Kafka (`apache/kafka`) через Testcontainers,
поэтому внешние сервисы мокать вручную не требуется. Тесты, требующие Docker, помечены
`@Testcontainers(disabledWithoutDocker = true)` — без Docker они пропускаются, но CI всегда запускает их.

Покрытие JaCoCo: `target/site/jacoco/index.html`. В профиле `ci` включён порог 50% по строкам;
при меньшем покрытии сборка падает. Контрольный локальный прогон: 85 тестов (9 интеграционных),
0 failures/errors/skipped, LINE coverage 84.82%, BRANCH 66.67%.

## CI

GitHub Actions (`.github/workflows/ci.yml`) на каждый push и pull request:

1. JDK 21 (Temurin);
2. `./mvnw -B -Pci verify` — компиляция, unit- и интеграционные тесты, JaCoCo check;
3. выгрузка отчётов surefire и JaCoCo как артефактов.

## Структура проекта

```
src/main/java/ru/example/cdr
├── api/            REST-контроллеры и DTO
├── config/         Kafka topics, async executor, properties, error handling
├── domain/         JPA-сущности и enum'ы
├── kafka/          consumer, producer, генератор, события
├── repository/     Spring Data JPA репозитории
└── service/        тарификация, баланс, обработка CDR, репликация
src/main/resources
├── db/migration/   Flyway-миграции
├── redis/          Lua-скрипт атомарного изменения баланса
└── application.yaml
```

## Ограничения MVP

- **Exactly-once не гарантируется.** Списание в Redis атомарно и защищено от дублей в пределах TTL
  результата/маркера (24 ч). После истечения TTL или потери ключей Redis повторная доставка CDR может
  списать деньги повторно; `call_record`/`ledger_entry` при этом не задублируются (`event_id` unique).
- **Репликация в PostgreSQL асинхронная и недолговечная.** Очередь репликации находится в памяти
  приложения. Kafka offset подтверждается после постановки задачи в очередь, а не после коммита в БД;
  при аварийной остановке или после 3 неудачных попыток запись теряется (логируется ошибка).
  Для production нужен outbox/транзакционный журнал или Kafka Connect.
- **Пополнение (`POST /top-up`) не идемпотентно:** при повторе HTTP-запроса баланс пополнится ещё раз.
  Для production — `operationId`/idempotency key.
- **Публикация в `block-services` не входит в атомарную транзакцию со списанием.** Возможны обе
  крайности: при исчерпании retry отправки исходный CDR уйдёт в DLT, хотя деньги уже списаны;
  при параллельной доставке дубля два обработчика могут опубликовать два одинаковых уведомления
  (получателю нужна дедупликация по `eventId`). Для production — долговечный outbox.
- **`POST /api/accounts` перезаписывает баланс в Redis до синхронного снапшота в PostgreSQL.**
  При сбое БД возможна рассинхронизация; операция не является идемпотентной.
- **Redis — источник истины по балансу в реальном времени.** При полной потере Redis баланс
  восстанавливается из последнего PostgreSQL-снапшота (возможна потеря последних асинхронных операций).
  `MAX(last_seq)` при восстановлении используется только на холодном пути списания; `top-up`/`reset`
  передают версию одного счёта, а гонка между проверкой ключей и Lua может дать fallback `0`. Поэтому
  монотонность `last_seq` при частичной потере Redis не гарантируется — для production нужна
  долговечная версия операции или барьер восстановления.
- **Миграция `V3__rub_currency.sql`** добавляет CHECK `currency = 'RUB'`. На существующей БД с ранее
  созданными не-RUB тарифами она не применится: перед обновлением проверьте и исправьте такие данные
  вручную (без молчаливой смены валюты).
- **Kafka consumer** использует фиксированные имена топиков (`cdr-events`, `block-services`,
  `cdr-events.DLT`) и `groupId=cdr-processor`; переменных окружения для их переопределения нет.
- **Нет аутентификации/авторизации REST API** (учебный проект). Actuator открывает только `health` и
  `info`; данные абонентов — синтетические. Для общего стенда нужны auth и сетевые ограничения.
- **Один инстанс приложения**; горизонтальное масштабирование consumer'ов возможно, но требует
  пересмотра идемпотентности, порядка репликации и общего Lua-счётчика.
