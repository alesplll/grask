# Quota Service

Сервис на Rust проверяет, хватает ли пользователю и бакету квоты на запись. Лимиты хранятся в Redis, расход определяется по каталогу Metadata в PostgreSQL.

## Назначение и возможности

Quota ограничивает число бакетов пользователя, количество сохраняемых версий и их суммарный размер. Чтение и освобождение места доступны даже при исчерпанной квоте или остановленной Quota.

## Архитектура и зависимости

```text
Gateway → Quota → quota-redis (лимиты)
                → Metadata.QuotaLedger → PostgreSQL (бакеты, версии, резервы)
Gateway → Metadata.UploadService → PostgreSQL (публикация или отмена)
```

Quota передаёт действующие лимиты в Metadata. В транзакции PostgreSQL запросы на увеличение расхода одного владельца по очереди получают блокировку `pg_advisory_xact_lock`. После блокировки отдельный запрос читает свежий снимок каталога. Это защищает общий лимит и при одновременных загрузках в разные бакеты.

## Структура проекта

```text
src/main.rs                 process entrypoint
src/lib.rs                  public modules
src/app.rs                  wiring, background flush, lifecycle
src/config.rs               environment parsing
src/domain/                 quota types и errors
src/cache/memory.rs         in-memory usage/limits
src/repository/             trait и Redis implementation
src/service/quota.rs        reserve/update business logic
src/transport/grpc.rs       protobuf mapping и gRPC handler
src/metrics.rs              OpenTelemetry metrics
tests/                      gRPC и Redis integration tests
```

## API

[Контракт gRPC](../../shared/api/quota/v1/quota.proto). Идентификаторы имеют вид `user:<UUID>` и `bucket:<UUID>`. Имя бакета при повторном создании может указывать на другой UUID.

| RPC | Назначение |
|---|---|
| `CreateBucket` | Проверить лимит владельца и создать бакет одной транзакцией |
| `ReserveUpload` | Зарезервировать одну версию и указанный суммарный объём байтов |
| `GetUsage` | Прочитать расход из каталога, включая активные резервы |
| `SetQuota` / `GetQuota` | Записать или прочитать явные лимиты. Без явной настройки GetQuota возвращает NotFound, при записи действуют значения по умолчанию |
| `DeleteSubject` | Снять явные лимиты. Сохранённые в каталоге версии продолжают учитываться |
| `HealthCheck` | Проверить доступность Redis |
| `CheckQuota` / `UpdateUsage` | Прежний интерфейс для сторонних идентификаторов. Для UUID пользователей и бакетов возвращает FailedPrecondition |

## Данные и основные сценарии

### Единицы учёта

- `buckets` — количество бакетов владельца. Для самого бакета счётчик равен нулю.
- `objects` — число зафиксированных версий с файлом и активных резервов. Пустой файл занимает одну единицу. Маркер удаления не занимает единиц и сохраняет расход исторических версий.
- `bytes` — сумма размеров этих версий и резервов. Например, две загрузки по 4 байта под одним ключом занимают 8 байт и две единицы, пока обе версии хранятся в каталоге.

### Запись и восстановление

1. Metadata создаёт ожидающую версию через BeginUpload. Gateway передаёт в ReserveUpload UUID владельца, бакета, операции и версии. Для известного размера резервируется полный объём. Без Content-Length сначала резервируется одна версия с нулевым размером, затем перед каждой отправкой в Storage передаётся суммарное число прочитанных байтов. Повтор или запоздавший меньший объём не увеличивает резерв.
2. CommitUpload сверяет размер с резервом и публикует версию. В [представлении quota_charges](../metadata/migrations/20261230000000_catalog_quota.sql) резерв сменяется зафиксированной версией. AbortUpload освобождает резерв. Повтор команды возвращает сохранённый результат.
3. Окончательное удаление версии освобождает квоту в транзакции каталога. Физическая очистка файла идёт позже через Kafka. Повторная доставка события не меняет расход. После удаления бакета освобождается одна единица `buckets`.
4. При каждом GetUsage и проверке лимита Metadata считает расход по текущим строкам каталога. После потери ответа или перезапуска не требуется восстанавливать счётчики из дельт. До открытия gRPC Metadata отменяет просроченные операции партиями по 100, затем проверяет их раз в минуту. Пока не истекли 24 часа от BeginUpload, резерв сохраняется, поскольку загрузка ещё может продолжаться.
5. Если Quota, Redis с лимитами или каталог недоступны, рост расхода блокируется. Чтение и DELETE обходятся без Quota, но требуют доступности соответствующих сервисов данных и авторизации.

### Обновление существующего стенда

Приостановите запись, дождитесь активных PUT и остановите Gateway и Quota. Сохраните явные лимиты до остановки старого Redis. В прежнем Compose его данные не переживают перезапуск. В новом Compose отдельный `quota-redis` сохраняет лимиты в томе `quota-limits` с AOF и `appendfsync always`. Сессии Auth и кеш AuthZ остаются в прежнем Redis.

Для стандартного Compose с DB 1 запустите `docker compose --profile services up -d --wait quota-redis`. Если лимиты уже задавались, перенесите ключи `quota:limit:*` до возобновления записи. Например, для одного ключа выполните из корня следующие команды, указав реальный UUID. COPY сохраняет исходный ключ и без REPLACE не перезаписывает существующий лимит.

```bash
docker compose exec -T redis redis-cli -n 1 --scan --pattern 'quota:limit:*'
key='quota:limit:user:<UUID>'
docker compose exec -T redis redis-cli -n 1 MIGRATE quota-redis 6379 "$key" 1 5000 COPY
docker compose exec -T quota-redis redis-cli -n 1 HGETALL "$key"
```

Сверьте все явные лимиты с исходными. Старые счётчики `quota:usage:*` для UUID не нужны. Примените миграции Metadata по `20261230000000` включительно, обновите Metadata, Quota и Gateway вместе. До открытия записи проверьте GetQuota и GetUsage. Откат схемы требует остановки PUT и завершения всех резервов.

## Конфигурация

```dotenv
GRPC_PORT=50055
METADATA_GRPC_ADDR=127.0.0.1:50052
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_DB=1
REDIS_FLUSH_INTERVAL_MS=500
DEFAULT_USER_BYTES_LIMIT=10737418240
DEFAULT_USER_OBJECTS_LIMIT=-1
DEFAULT_USER_BUCKETS_LIMIT=100
DEFAULT_BUCKET_BYTES_LIMIT=-1
DEFAULT_BUCKET_OBJECTS_LIMIT=-1
```

Значение 100 buckets — собственный default проекта, не текущий AWS quota. При превышении лимита Gateway возвращает 507 `QuotaExceeded`. Это расширение Grask.

Для локальной Rust-сборки нужен `protoc`, потому что `build.rs` компилирует proto.
Dockerfile устанавливает его через `protobuf-dev`.

Полный набор параметров определён в `src/config.rs`. При запуске внутри Compose
используется container address Redis; при запуске с хоста — опубликованный host
address.

### Дополнительные переменные

| Переменная | Default кода / назначение |
|---|---|
| `REDIS_PASSWORD` | не задан; используется при формировании URL |
| `SERVICE_NAME`, `ENVIRONMENT` | `quota`, `development` |
| `LOG_LEVEL`, `LOG_JSON` | `info`, `true` |
| `ENABLE_OTLP`, `OTLP_ENDPOINT` | `false`, `http://otel-collector:4317` |

Все лимиты перечислены выше; `-1` означает unlimited. Redis DB 1 отделяет Quota
от AuthZ DB 0. Параметры загружаются один раз в `OnceLock`.

## Запуск

### Локально

Из корня репозитория, с установленным Rust toolchain и `protoc`:

```bash
docker compose up -d redis
# Для каталоговых операций запустите Metadata и её зависимости.
docker compose --profile services stop quota
cargo run -p quota-service
```

Запуск из корня использует defaults и окружение корня: Redis localhost, DB 1,
flush 1000 ms. Чтобы читать сервисный `.env`, запускайте Cargo из `services/quota`;
в нём flush 500 ms. Не запускайте контейнер и local process одновременно на 50055.

### Docker

Из корня:

```bash
docker compose --profile services up --build -d metadata quota
docker compose logs -f quota
```

Compose направляет Quota к `quota-redis:6379` и `metadata:50052`, включает OTLP и задаёт
`http://otel-collector:4317`. Collector запускается через `make up-observability`.

## Примеры использования

Расход владельца можно проверить без изменения данных.

```bash
grpcurl -plaintext -d '{"subject_id":"user:<UUID>"}' localhost:50055 opens3.quota.v1.QuotaService/GetUsage
```

Следующий пример относится только к прежнему API для тестового идентификатора без UUID. Он резервирует 3 байта и один объект, затем освобождает резерв без записи файла.
Выполняйте компенсацию только после `allowed=true`:

```bash
grpcurl -plaintext -d '{"subject_id":"user:docs-demo","bucket_id":"bucket:docs-demo","delta":{"bytes":"3","objects":"1"}}' \
  localhost:50055 opens3.quota.v1.QuotaService/CheckQuota
grpcurl -plaintext -d '{"subject_id":"user:docs-demo"}' \
  localhost:50055 opens3.quota.v1.QuotaService/GetUsage
grpcurl -plaintext -d '{"subject_id":"user:docs-demo","bucket_id":"bucket:docs-demo","delta":{"bytes":"-3","objects":"-1"}}' \
  localhost:50055 opens3.quota.v1.QuotaService/UpdateUsage
```

`allowed=false` и `code` описывают отказ квоты в обычном ответе. При timeout нельзя
вслепую повторить reserve или compensation: результат первой мутации неизвестен.
В SetQuota указывайте все три лимита; пропущенный числовой protobuf field равен
нулю, для unlimited нужен `-1`.

## Наблюдаемость и диагностика

```bash
grpcurl -plaintext localhost:50055 opens3.quota.v1.QuotaService/HealthCheck
```

RPC проверяет Redis. Compose проверяет TCP-порт внутри контейнера через
`127.0.0.1:50055`. Сервер слушает IPv4, а `localhost` в Alpine может указывать
на `::1`, из-за чего `nc -z localhost 50055` возвращает код 1 при работающем RPC.

Для прежнего интерфейса при сбое flush смотрите `quota_redis_flush_errors_total`,
`quota_redis_flush_total`, `quota_redis_flush_entries` и `quota_redis_flush_duration_seconds`
из [src/metrics.rs](src/metrics.rs). Dashboard: [quota.json](../../infra/otel/grafana/dashboards/quota.json).
После неуспешного flush dirty keys сохраняются для повтора; это не защищает от падения процесса до сохранения памяти.

## Разработка и тесты

В CI используется Rust 1.95.0. Запускайте команды из корня и выделите Redis DB 15 для тестов.

```bash
cargo test --locked -p quota-service --test grpc
TEST_REDIS_URL=redis://localhost:6379/15 cargo test --locked -p quota-service --test redis -- --include-ignored
```

Для Redis tests с меткой `#[ignore]` нужен аргумент `--include-ignored`.
При недоступности Redis эти тесты завершаются ошибкой.
Rust stubs создаёт `build.rs` при Cargo build; shared Go/Python clients обновляются
через `make generate-quota-go` / `make generate-quota-py` после `make install-deps`.

```bash
cargo fmt -p quota-service -- --check
cargo clippy --locked -p quota-service -- -D warnings
cargo test --locked -p quota-service
```

Redis integration tests запускаются согласно `.github/workflows/quota-ci.yml` и
требуют доступный Redis. gRPC tests поднимают in-process Tonic server.

## Ограничения и дальнейшие работы

- Суммирование версий зависит от размера каталога владельца. Стоимость запросов при большом числе версий и мелких порциях потока предстоит измерить.
- Проверка лимитов использует значения Redis на момент запроса. Изменение лимита не отменяет уже подтверждённые резервы.
- Квота отражает логический объём. Потерянные файлы и задержки физической очистки требуют отдельной проверки Storage.
- Для сторонних идентификаторов прежний интерфейс использует DashMap и периодическую запись в Redis. Его дельты не защищены от повторов.

## Связанные документы

- [Обзор проекта](../../README.md) и [первый запуск](../../GETTING_STARTED.md).
- [Карта документации](../../docs/README.md).
