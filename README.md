# Grask

<p align="center">
  <img src="docs/badges/go.svg" alt="Go 1.26.12" />
  <img src="docs/badges/python.svg" alt="Python 3.12" />
  <img src="docs/badges/rust.svg" alt="Rust 1.95" />
  <img src="docs/badges/grpc.svg" alt="gRPC and Protobuf" />
  <img src="docs/badges/s3-api.svg" alt="S3 API · SigV4" />
  <img src="docs/badges/rebac.svg" alt="ReBAC" />
  <br />
  <img src="docs/badges/neo4j.svg" alt="Neo4j" />
  <img src="docs/badges/postgresql.svg" alt="PostgreSQL" />
  <img src="docs/badges/redis.svg" alt="Redis" />
  <img src="docs/badges/kafka.svg" alt="Kafka" />
  <img src="docs/badges/docker.svg" alt="Docker" />
  <br />
  <img src="docs/badges/opentelemetry.svg" alt="OpenTelemetry" />
  <img src="docs/badges/jaeger.svg" alt="Jaeger" />
  <img src="docs/badges/prometheus.svg" alt="Prometheus" />
  <img src="docs/badges/grafana.svg" alt="Grafana" />
  <img src="docs/badges/elasticsearch.svg" alt="Elasticsearch" />
  <img src="docs/badges/kibana.svg" alt="Kibana" />
</p>

Grask — **объектное хранилище с S3 API и графовой системой авторизации**. Его можно развернуть на своём сервере. Право чтения чужого файла Grask определяет по связям между пользователями, группами и объектами. Такую модель называют ReBAC (Relationship-Based Access Control).

[Первый запуск](GETTING_STARTED.md) · [Пример с boto3](services/gateway/README.md#примеры-использования) · [Сценарии и ответы API](docs/s3-e2e.md) · [Wiki](https://github.com/alesplll/grask/wiki)

## Как работает графовая авторизация

Анна состоит в группе «Аналитики». Группе разрешено читать отчёт `reports/december.pdf`. В графе это две связи.

**Анна** → состоит в группе → **Аналитики** → могут читать → **december.pdf**

Когда Анна запрашивает отчёт, Grask проверяет, есть ли у неё прямое разрешение или путь к файлу через группу. Если отозвать личное разрешение Анны, она по-прежнему сможет читать отчёт через «Аналитиков». Если затем исключить её из группы и других разрешений нет, следующий запрос вернёт **403 AccessDenied**.

Граф хранится в Neo4j. Через Gateway владелец бакета может выдать и отозвать прямое право чтения текущей версии файла. Группами и их правами управляют через внутренний API [сервиса авторизации AuthZ](https://github.com/alesplll/grask/wiki/AuthZ).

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

Перед передачей файла Metadata резервирует версию. Во время перезаписи читатели видят прежнее содержимое. После успешного PUT новая версия сразу доступна через GET, HEAD и LIST. [Как устроена публикация и как обновить стенд](services/metadata/README.md#повтор-загрузки-и-восстановление-результата).

Metadata фиксирует удаление объекта и команды очистки в одной транзакции PostgreSQL.
Из outbox они попадают в Kafka. `storage-cleanup` удаляет указанный blob,
а `authz-cleanup` отзывает права по UUID окончательно удалённого объекта. Каждый обработчик сохраняет UUID выполненных команд в своём томе SQLite.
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
