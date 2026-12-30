# Gateway: проект политики доступа и событий

В #51 выбран SigV4. [Действующая таблица операций Gateway](../services/gateway/README.md#подпись-и-права)
описывает статические и временные ключи, проверку READ по UUID поколения и права владельца (#78).
В #55 Gateway проверяет владельца по UUID из ключа. Удаление бакета и запись в PostgreSQL outbox атомарны.
Ниже приведён проект расширения политики от 11 сентября 2026 года. Сведения о
событиях отражают состояние на ту дату, до реализации очистки в #56.

## Границы ответственности

- Gateway аутентифицирует клиента, выводит identity и управляет запросом.
- Auth проверяет credentials через Users и выпускает JWT; GetIdentity возвращает UUID пользователя и срок действия токена.
- AuthZ принимает subject/action/resource, но не проверяет полномочия вызывающего
  WriteTuple/DeleteTuple. Gateway обязан защищать операции изменения графа.
- Quota проверяет лимиты при создании бакета и записи файла. Повтор ReserveUpload с тем же идентификатором и объёмом сохраняет прежний резерв.
- Storage фиксирует байты, Metadata — видимую версию; общий success barrier
  проходит после обоих шагов.

В #77 Gateway получил UUID пользователя через Auth.GetIdentity.

## Предлагаемый mapping операций

Все subject берутся из подтверждённой identity, а не из произвольного тела запроса.
Таблица ниже описывает возможное делегирование дополнительных прав. В #78 владелец определяется по Metadata, делегируется только READ текущего объекта.

| Операция | Ресурс | Предлагаемая проверка | Дополнительное условие |
|---|---|---|---|
| GetObject / HeadObject | `object:<metadata_object_uuid>` | READ | читать конкретную committed version |
| ListObjects / HeadBucket | `bucket:<bucket_uuid>` | READ | не подменять object-проверкой |
| Новый PutObject | `bucket:<bucket_uuid>` | CREATE | ресурс нового object ещё не существует |
| Overwrite | `object:<metadata_object_uuid>` | WRITE | смена current pointer после Storage commit |
| CreateBucket | ещё нет bucket | authenticated account policy | reserve bucket quota; без Check на вымышленном ресурсе |
| ListBuckets | учётная запись | authenticated identity | owner_id из identity, не произвольный request |
| DeleteObject | `object:<metadata_object_uuid>` | DELETE | отдельно выбрать unversioned/delete marker/permanent version delete |
| DeleteBucket | `bucket:<bucket_uuid>` | ADMIN | lifecycle emptiness и запрет гонки с новыми записями |
| Initiate multipart | bucket при новом key, object при overwrite | CREATE / WRITE соответственно | durable связь upload с key и initiator |
| UploadPart / Complete | ресурс, сохранённый в upload intent | повторная CREATE / WRITE по типу загрузки | проверить initiator и допустимое состояние upload |
| Abort multipart | ресурс из upload intent | initiator с правами на загрузку либо ADMIN | не отменять committed результат |
| Grant / Revoke direct permission | точный target resource | ADMIN у инициатора | затем WriteTuple / DeleteTuple |

Policy членства в группах требует отдельного решения об администраторах группы:
ADMIN на bucket не даёт автоматически право менять MEMBER_OF произвольной группы.

Уровни включают нижние: ADMIN > DELETE > CREATE > WRITE > READ. Следовательно,
CREATE выше WRITE; если нужны независимые полномочия, потребуется изменение модели.
Само ребро PARENT_OF не распространяет bucket permission на новый object. После
создания нужно либо явно назначать direct tuples по принятой policy, либо отдельно
реализовать наследование. Приведённый mapping не решает это автоматически.

## Write flow и неопределённый исход

```text
Проверка владельца → BeginUpload → ReserveUpload → StoreOwnedObject
  → CommitUpload для зарезервированной версии → HTTP 200
```

В [протоколе PUT](../services/metadata/README.md#повтор-загрузки-и-восстановление-результата) прежняя версия доступна до публикации. Отмена освобождает резерв в Metadata. При потере ответа расход определяется по состоянию версии. Публичный multipart пока не реализован.

## Существующие события

| Topic | Producer | Consumer | Payload | Retry / ограничение |
|---|---|---|---|---|
| `auth-changes` | AuthZ AuditProducer | отдельный cache invalidator для tuple events | tuple_written/tuple_removed: timestamp, tuple(subject/relation/object), invalidation_hints | hints не покрывают все group-derived decisions; нет outbox |
| `auth-changes` | тот же producer | audit sink не подключён как гарантия | ACCESS_GRANTED/ACCESS_DENIED: timestamp, subject, action, object | отдельного allowed/from_cache/level нет; callback логирует failure |
| `object-deleted` | Metadata | storage-cleanup, authz-cleanup | event_id, generation, object_id, version_id, blob_id, retire_object | PostgreSQL outbox и журнал event_id каждого обработчика |
| `bucket-deleted` | Metadata | AuthZ cleanup пока отсутствует | event_id, bucket_id, generation, bucket_name | PostgreSQL outbox до подтверждения Kafka |

Имена соответствуют development wiring; Metadata topics читаются из config,
AuthZ topic сейчас задан default конструктора. Внутри Docker Kafka — `kafka:29092`,
с хоста — `localhost:9092`.

## Проектируемые события

Названия ниже — кандидаты, **не существующая интеграция**:

| Кандидат topic | Producer → Consumer | Минимальный смысл payload | Идемпотентность |
|---|---|---|---|
| `object-stored` | Storage/coordinator → Metadata recovery | operation_id, version_id, blob_id, size, checksum, durable intent correlation | finalize только известного intent; одинаковый terminal result |
| `object-aborted` | lifecycle coordinator → Storage cleanup | event_id, operation_id, upload_id/generation, точные pending blob refs | не удалять committed version или upload другого поколения |
| `object-deleted` (расширение) | Metadata outbox → Storage GC/AuthZ | event_id, generation, version_id, полный набор blob/replica refs | отдельные durable dedup/checkpoints каждого consumer |
| `bucket-deleted` (расширение) | Metadata outbox → AuthZ cleanup | event_id, bucket_id/generation, bucket_name | позднее событие не затрагивает новый bucket с тем же именем |

Исторические `object-blob-stored` / `object-delete-requested` — альтернативные
названия, не дополнительные обязательные topics. Event schemas нужно принять до
реализации producer и consumer. Payload одного blob не позволяет восстановить
bucket/key/owner без durable intent. Delete marker не является командой GC всех
исторических версий.

## Ошибки внешнего API

Для новых операций Gateway должен учитывать операцию и
domain error, а не механически переводить любой gRPC код в один HTTP статус:
missing bucket, missing key, invalid range, quota denial и временная недоступность
зависимости имеют разный смысл. `507/QuotaExceeded` — расширение Grask,
но его нельзя объявлять универсальным S3-контрактом.

Gateway возвращает XML с Code, Message и RequestId.
Примеры внутренних gRPC errors находятся в README сервисов. `UNAVAILABLE` не
доказывает, что мутация не произошла, и не делает её повтор безопасным.

## Критерии принятия

- Неверная identity или DENY не приводят к mutation или reserve.
- Создание нового key, overwrite и multipart проходят одну согласованную policy.
- Grant/revoke защищены проверкой инициатора; race/stale cache учитываются явно.
- Потерянный ответ не создаёт второй reserve/version и не освобождает успешный reserve.
- Следующий GET/HEAD/LIST после внешнего успеха видит committed version.
- Late delete адресует поколение/версию, а не только переиспользуемое имя.
