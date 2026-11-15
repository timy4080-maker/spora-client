# C-03: Relay API и хранение

Владельцы: команда Relay реализует сервер; Client Delivery и Gateway реализуют клиентов. Форматы — [openapi.json](openapi.json), общие правила — [invariants.md](invariants.md). Relay не получает E2EE identity или ключи пользователя.

## Ресурс очереди

Одна очередь обслуживает одного отправителя/направление/устройство получателя. Другой relay или другое устройство — другая очередь и credentials. Оператор предоставляет provisioning capability с квотой; это не глобальная учётная запись пользователя.

Клиент заранее генерирует и сохраняет queue ID, generation и три разных токена. В provisioning-запрос отправляются только их SHA-256. Сервер не возвращает секреты, поэтому потеря ответа не требует восстановления токенов на сервере. Повтор создания с теми же полями возвращает тот же QueueInfo; любое отличие — конфликт. Повтор не списывает provisioning-квоту второй раз. Коллизии с очередями другого provisioning principal не раскрывают их параметры и дают `FORBIDDEN`.

| HTTP | Операция | Capability | Результат |
|---|---|---|---|
| GET `/v1/capabilities` | Прочитать возможности сервиса | Без bearer; TLS проверяется | ServiceCapabilities |
| POST `/v1/queues` | Создать очередь | Provisioning | 201 впервые / 200 повтор; QueueInfo |
| GET `/v1/queues/{queue_id}?generation=…` | Проверить настройки | Read или Admin | QueueInfo |
| PUT `/v1/queues/{queue_id}/messages/{delivery_id}` | Сохранить envelope | Write | 201 впервые / 200 повтор; StoreResponse |
| GET `/v1/queues/{queue_id}/messages?generation=…&after=…&limit=…` | Получить страницу | Read | MessagePage |
| PUT `/v1/queues/{queue_id}/messages/{delivery_id}/consumption` | Освободить транспортную копию | Read | 204, идемпотентно |
| POST `/v1/queues/{queue_id}/suspend` | Запретить новые записи | Admin | QueueInfo; чтение остаётся доступным |

Все операции кроме capabilities требуют соответствующий bearer. Авторизация выполняется до выдачи информации о существовании записи. Generation передаётся в query для GET и в body для остальных queue-операций. Несовпадение — `GENERATION_MISMATCH`, без автоматического сброса курсора.

## Принятие сообщения

MessagePut: `generation`, `envelope_b64url`, `envelope_sha256`, `expires_at_ms`. Envelope — непрозрачные защищённые байты конкретного маршрута. Relay проверяет кодирование, размер и SHA-256, но не проверяет E2EE-подлинность содержимого. Хеш сам по себе не удостоверяет автора.

Порядок обработки: authenticate → validate structural bounds → проверить dedup key `(queue_id, generation, delivery_id)` → сравнить immutable fields → при новой записи проверить suspension/expiry/quota → транзакция → commit → ответ.

Для новой записи одна транзакция:

1. Резервирует полезные байты, запись и накладные расходы.
2. Назначает следующий seq и увеличивает high watermark очереди.
3. Сохраняет envelope, digest, immutable expiry и accepted time.
4. Сохраняет record идемпотентности и, если есть push, событие в отдельный outbox.

До commit `stored` запрещён. ACK после commit, потерянный в сети, исправляется повтором PUT. Тот же digest при разных фактических байтах не используется как разрешение проигнорировать конфликт: сравнение immutable полей включает сохранённые байты.

StoreResponse имеет `state = stored | consumed` и исходный StorageReceipt: service_id, queue_id, generation, delivery_id, seq, digest, accepted_at_ms, expires_at_ms. `consumed` означает отсутствие транспортной копии вследствие разрешённого consume, не доказательство расшифрования. Повтор после consume возвращает исходный receipt с `state=consumed`, не новый `stored`. После expiry повтор PUT получает 410, даже если tombstone ещё существует.

Suspended очередь принимает только точные повторы ранее принятых неистёкших delivery. Новые ID получают 423. Автоматического resume нет: миграция создаёт новую очередь. Оператор не удаляет неистёкшее обязательство из-за последующего уменьшения лимитов.

## Выдача и курсор

GET использует консистентный снимок очереди. Из записей с `seq > after` выбираются неистёкшие, неconsumed записи по возрастанию seq. Если достигнут limit и ещё есть подходящие записи, `next_after` равен seq последней возвращённой; `has_more=true`. Иначе `next_after` равен snapshot high watermark и `has_more=false`. `after > high_watermark` — INVALID_ARGUMENT; не возвращать молча пустую страницу.

Пробелы seq после consume/expiry допустимы. Не надо держать курсор на навсегда удалённом seq. Страница содержит `queue_id`, `generation`, `next_after`, `has_more`, `items`. `items` содержат receipt и envelope. GET не удаляет данные и не продвигает серверный device watermark.

Client сохраняет страницу в durable inbox вместе с новым `next_after` одной транзакцией. Только затем отправляет consume для каждой сохранённой копии. В той же транзакции создаются durable consume jobs; после crash worker повторяет consume независимо от повторного GET и применения inbox (см. [C-02](client-core.md)). Применение E2EE может идти позже из inbox; его ошибки не теряют blob.

Consume проверяет read capability и generation. Для существующего live delivery атомарно освобождает payload и ставит tombstone. Для уже consumed/expired/неизвестного delivery в существующей авторизованной очереди — 204 без эффекта. Это подтверждение идемпотентного запроса, а не утверждение, что сообщение существовало. Другие очереди и устройства не затрагиваются.

## Хранилище и аварии

Минимальные сущности: queues, messages, idempotency_tombstones, outbox_notifications; любые индексы — производные. Seq не откатывается после restart. GC удаляет payload после expiry, tombstone — после expiry+24h; high watermark сохраняется.

SQLite допустим с подходящими настройками долговечности и проверкой power-loss модели; WAL без синхронизации не достаточен. Crash testing различает kill процесса и потерю диска/питания. `stored` означает локальную долговечность в документированной модели, не переживание уничтожения носителя. Узел, восстановившийся из снимка с потерей уже подтверждённых записей, не должен молча продолжать ту же очередь как целую: переводит её в broken/read-only и требует нового маршрута.

Критерии завершения RELAY-01: [AC-01–AC-06](../../team/acceptance.md). Не входят: публикация directory, E2EE-decrypt, поиск пользователей, группы, blob storage, собственная репликация между релеями.
