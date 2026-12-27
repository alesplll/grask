# Grask

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.26.12-00ADD8?logo=go" alt="Go 1.26.12" />
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white" alt="Python 3.12" />
  <img src="https://img.shields.io/badge/Rust-1.95-000000?logo=rust&logoColor=white" alt="Rust 1.95" />
  <img src="https://img.shields.io/badge/gRPC-Protobuf-00C7B7" alt="gRPC and Protobuf" />
  <img src="https://img.shields.io/badge/S3%20API-SigV4-FF9900" alt="S3 API · SigV4" />
  <img src="https://img.shields.io/badge/ReBAC-Authorization-6B46C1" alt="ReBAC" />
  <br />
  <img src="https://img.shields.io/badge/Neo4j-Graph%20DB-008CC1?logo=neo4j&logoColor=white" alt="Neo4j" />
  <img src="https://img.shields.io/badge/PostgreSQL-Metadata-4169E1?logo=postgresql&logoColor=white" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/Redis-Cache-DC382D?logo=redis&logoColor=white" alt="Redis" />
  <img src="https://img.shields.io/badge/Kafka-Events-231F20?logo=apachekafka&logoColor=white" alt="Kafka" />
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white" alt="Docker" />
  <br />
  <img src="https://img.shields.io/badge/OpenTelemetry-Tracing-425CC7?logo=opentelemetry&logoColor=white" alt="OpenTelemetry" />
  <img src="https://img.shields.io/badge/Jaeger-Tracing-66CFE3?logo=jaeger&logoColor=white" alt="Jaeger" />
  <img src="https://img.shields.io/badge/Prometheus-Metrics-E6522C?logo=prometheus&logoColor=white" alt="Prometheus" />
  <img src="https://img.shields.io/badge/Grafana-Dashboards-F46800?logo=grafana&logoColor=white" alt="Grafana" />
  <img src="https://img.shields.io/badge/Elasticsearch-Logs-005571?logo=elasticsearch&logoColor=white" alt="Elasticsearch" />
  <img src="https://img.shields.io/badge/Kibana-UI-E8488B?logo=kibana&logoColor=white" alt="Kibana" />
</p>

Grask — объектное хранилище, которое можно развернуть на своём сервере. Приложения загружают и скачивают файлы через S3 API. Владелец решает, кто может читать каждый файл.

Например, команда хранит отчёты в общем контейнере для файлов — бакете. Владелец открывает коллеге один отчёт. Коллега может скачать свежую версию по известному пути, но не видит список остальных файлов и не может менять данные. После отзыва единственного разрешения следующий запрос на чтение вернёт 403.

[Первый запуск](GETTING_STARTED.md) · [Пример с boto3](services/gateway/README.md#примеры-использования) · [Сценарии и ответы API](docs/s3-e2e.md) · [Wiki](https://github.com/alesplll/grask/wiki)

## Что уже умеет Grask

- **Хранить файлы.** Можно создать бакет, загрузить объект и сразу найти его по префиксу, проверить размер или скачать. После удаления ключ исчезает из списка. Пустой бакет можно удалить.
- **Читать часть файла.** Клиент может запросить диапазон байтов или скачать файл только при изменении ETag либо даты.
- **Сохранять историю.** В бакете с включённым версионированием владелец может читать прошлые версии. Обычное удаление скрывает ключ и сохраняет историю.
- **Управлять доступом.** После входа пользователь получает временные ключи. Владелец выдаёт и отзывает право чтения отдельного объекта. При перезаписи право сохраняется, при окончательном удалении и создании нового объекта с тем же именем — нет.
- **Ограничивать объём загрузок.** Перед записью Grask резервирует место в квотах пользователя и бакета. Если лимит превышен, прежняя версия остаётся доступной.

Сейчас Grask рассчитан на доверенную сеть и один узел хранения. Поддерживается [часть операций S3](services/gateway/README.md#api) с подписью SigV4, регионом `us-east-1` и адресом вида `/{bucket}/{key}`. Составная загрузка и включение версионирования через S3 API пока недоступны. Автоматическая сверка квот после сбоев и удаления запланирована в [#80](https://github.com/alesplll/grask/issues/80).

## Быстрый старт

Для локального запуска нужны Docker с Compose 2.24+, Make и Python 3. Запустите сервисы из корня репозитория и проверьте готовность Gateway.

```bash
make up-gateway
curl -i http://127.0.0.1:8080/readyz
```

Ответ `200 OK` означает, что Gateway готов принимать запросы. [Создайте бакет и загрузите файл](services/gateway/README.md#примеры-использования) или выполните `make smoke-gateway` с Go 1.26.12. Команда `make down` остановит сервисы и сохранит данные.

Для сквозной проверки на отдельном стенде выполните [`make test-s3-e2e`](docs/s3-e2e.md). Команда сама запускает сервисы и удаляет тестовые данные.

## Как устроен Grask

| Сервис | Реализация | Порт на хосте | Основные зависимости |
|---|---|---:|---|
| Auth | Go | 50050 (localhost) | Users, Redis |
| AuthZ | Python | 50051 | Neo4j, Redis, Kafka |
| Metadata | Go | 50052 | PostgreSQL, Kafka |
| Storage | Go | 50053 | локальная файловая система |
| Users | Go | 50054 (localhost) | PostgreSQL |
| Quota | Rust | 50055 | Redis |
| [Gateway](services/gateway/README.md) | Go, HTTP API | 8080 (localhost) | Metadata, Storage, AuthZ, Auth, Quota |

Storage хранит неизменяемые файлы и поддерживает обычную и составную загрузку через
внутренний gRPC API. Metadata связывает ключи и версии объектов с файлами в Storage.

<details>
<summary>Команды разработчика и устройство сервисов</summary>

Основные команды Makefile

```bash
make up-services
make up-gateway
make smoke-gateway  # автоматическая проверка PUT/GET/HEAD/DELETE на запущенных сервисах
make test-s3-e2e    # клиенты S3, права, квоты и отказы сервисов
make up-e2e         # PostgreSQL для интеграционных тестов Metadata
make test-metadata-integration
make test-metadata-integration-local
make up-observability
make down          # остановить все профили текущего Compose-проекта
make down-volumes  # также удалить его тома с локальными данными
make generate
```

## Ответственность сервисов

### Auth

`Login` проверяет логин и пароль через Users и возвращает refresh token.
`GetAccessToken` выпускает access token для активной сессии. При ротации
`GetRefreshToken` заменяет текущий идентификатор в Redis 7.4+. Повторное
использование предыдущего refresh JWT отзывает всю сессию этого входа.
Redis также хранит счётчики неудачных входов. Ограничение частоты запросов действует в пределах одного процесса.

### Users

Users хранит учётные записи в PostgreSQL и предоставляет Create, Get, Update,
UpdatePassword, Delete и ValidateCredentials. Сервис рассчитан на внутреннюю сеть:
текущий gRPC server не проверяет JWT и не ограничивает переданный `user_id`
идентичностью вызывающего. Kafka-события пользователей сейчас не публикуются.

### AuthZ

AuthZ проверяет прямые `HAS_PERMISSION` и разрешения групп, достижимых через
`MEMBER_OF`; более высокий permission level включает нижние. Ребро `PARENT_OF`
можно хранить, но текущая проверка не наследует по нему разрешения bucket → object.
AuthZ проверяет версии членства и прав в Neo4j до и после чтения решения.
Compose запускает `authz-invalidator` для доставки событий из outbox в Kafka
и очистки Redis. Отзыв прав действует независимо от задержки обработчика.

### Metadata

Metadata фиксирует удаление объекта и команды очистки в одной транзакции PostgreSQL.
Из outbox они попадают в Kafka. `storage-cleanup` удаляет указанный blob,
а `authz-cleanup` отзывает права по UUID окончательно удалённого объекта.
В бакете с версионированием обычный DELETE ставит маркер и сохраняет историю.
Удаление пустого бакета и запись события в `bucket_delete_outbox` выполняются в одной транзакции. Повторное создание бакета под тем же именем даёт ему новый UUID.

### Storage

Для загрузок Gateway заранее выбирает UUID файла. Storage записывает временный
файл, проверяет размер, синхронизирует данные и публикует файл без замены
существующего. После этого Metadata фиксирует версию и результат операции вместе.
Репликация и placement service пока не реализованы.

### Quota

`CheckQuota` одновременно проверяет и резервирует положительную дельту. После
успешной операции ту же дельту нельзя повторно передавать в `UpdateUsage`; при
неуспехе резерв надо компенсировать отрицательной дельтой. Текущая атомарность
ограничена одной записью и одним процессом Quota, поэтому сервис пока рассчитан на
одну активную реплику.

### Gateway

Gateway принимает PUT, GET, HEAD и DELETE по `/{bucket}/{key}`. Владелец получает список объектов через `GET /{bucket}?list-type=2`.
`GET /healthz` проверяет процесс, `GET /readyz` проверяет ключи и зависимости.
Он вызывает Storage и Metadata последовательно и возвращает успех записи только
после регистрации текущей версии. Подробнее: [Gateway README](services/gateway/README.md).

</details>

## Структура репозитория

```text
services/               # auth, users, authz, metadata, storage, quota, gateway
shared/api/              # исходные protobuf-контракты
shared/pkg/go/           # сгенерированный Go-код
shared/pkg/py/           # сгенерированный Python-код
shared/pkg/go-kit/       # общие Go-компоненты
shared/pkg/py_kit/       # общие Python-компоненты
shared/pkg/rust-kit/     # общие Rust-компоненты
infra/                   # observability и инфраструктурные настройки
e2e/                     # общая инфраструктура интеграционных тестов
docs/                    # актуальные и датированные проектные документы
```

Сгенерированные файлы в `shared/pkg/go` и `shared/pkg/py` не редактируются
вручную. После изменения `shared/api` используйте `make generate`.

## Observability

```bash
make up-observability
```

| UI | Адрес |
|---|---|
| Jaeger | <http://localhost:16686> |
| Prometheus | <http://localhost:9090> |
| Grafana | <http://localhost:3000> |
| Kibana | <http://localhost:5601> |
| Neo4j Browser | <http://localhost:7474> |

Стандартный gRPC Health сообщает состояние процесса, установленное приложением.
Он не во всех сервисах проверяет доступность базы или диска. У Storage есть
отдельный custom HealthCheck для файлового каталога.

## Планы развития

Дальше планируем добавить управление версионированием существующих бакетов,
составную загрузку через Gateway и репликацию данных.
[Планы архитектуры](docs/README.md#проектируемая-архитектура) описывают рассматриваемые решения.

## Документация

- [Карта всей документации](docs/README.md)
- [Первый запуск](GETTING_STARTED.md)
- [Gateway](services/gateway/README.md)
- [Auth](services/auth/README.md)
- [Users](services/users/README.md)
- [AuthZ](services/authz/README.md)
- [Metadata](services/metadata/README.md)
- [Storage](services/storage/README.md)
- [Quota](services/quota/README.md)
- [GitHub Wiki](https://github.com/alesplll/grask/wiki)

## Разработка и вклад

[Проверки CI](docs/ci.md) описывают команды для локального запуска и имена обязательных заданий.

В README каждого сервиса приведены команды запуска, параметры окружения и примеры
запросов. Go-модули тестируются отдельно. Интеграционные тесты Metadata используют
выделенную PostgreSQL из `e2e/`. Для генерации клиентов установите `protoc`,
затем выполните `make install-deps` и `make generate`. Rust генерирует код при сборке Cargo.
