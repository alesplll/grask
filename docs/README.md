# Документация Grask

Grask хранит файлы и их версии на вашем сервере. Через S3 API приложение может записывать данные, читать их по ключу и получать список объектов. Владелец бакета управляет доступом к каждому файлу.

## С чего начать

- [Обзор возможностей](../README.md) и [первый запуск](../GETTING_STARTED.md).
- [Примеры с boto3](../services/gateway/README.md#примеры-использования) и [сценарии с ожидаемыми ответами](s3-e2e.md).
- [Архитектура и схемы запросов](https://github.com/alesplll/grask/wiki/Architecture).

## Сервисы

| Сервис | Ответственность | Документация |
|---|---|---|
| Auth | Проверка пароля через Users, выпуск и проверка JWT | [README](../services/auth/README.md) |
| Users | Учётные записи и хеши паролей | [README](../services/users/README.md) |
| AuthZ | Права пользователей и групп, кэш решений | [README](../services/authz/README.md) |
| Metadata | Бакеты, ключи и версии | [README](../services/metadata/README.md) |
| Storage | Хранение файлов и составная загрузка через gRPC | [README](../services/storage/README.md) |
| Quota | Резервирование и учёт квот | [README](../services/quota/README.md) |
| Gateway | Управление бакетами, HTTP PUT/GET/HEAD/DELETE объектов и ListObjectsV2 | [README](../services/gateway/README.md) |

## Текущее устройство и разработка

- [Проверки CI](ci.md) и их локальный запуск.
- [Filesystem Storage](storage-fs-architecture.md): фактические пути и commit.
- [Storage test inventory](../services/storage/tests.md): существующие проверки.
- [E2E kit](../e2e/README.md): библиотека интеграционных тестов Metadata и отдельная PostgreSQL.

## Проектируемая архитектура

Это проекты следующих этапов, а не готовый runtime:

- [Storage implementation plan](storage-service-implementation-plan.md).
- [Репликация, placement и варианты data path](distributed-storage-architecture.md).
- [Kubernetes deployment](kubernetes-deployment-plan.md).
- [Модель классов](class_diagram.md), [модель объектов](object_diagram.md),
  [последовательности операций](sequence_diagrams.md) — PlantUML с пояснениями статуса.
- [Gateway: проект политики доступа и событий](gateway-contract-plan.md).

Исходные подробные версии планов доступны в Git по commit
`e4b2cfbd94e965c04443dd7ff6d482cdd67b7e75`. Они содержат устаревшие контракты;
для разработки используйте актуальные тексты, а историю — для восстановления мотивации.

## Аудиты и исторические планы

- [Проверка исправлений от 11 сентября](documentation-review-2026-09-11.md):
  что осталось после первого исправления и что восстановлено.
- [Wiki audit от 2 апреля](wiki-audit-2026-04-02.md): исторический снимок.
- [План Users unit tests](users-service-unit-test-plan.md): датированный scope.
- [Опубликованная Wiki](https://github.com/alesplll/grask/wiki): отдельный
  репозиторий; её публикация не обновляется автоматически изменением `docs/`.
