# C-05 / C-06: MeshCore adapter и лабораторный radio wire v1

Владелец RADIO-01; совместные проверки SEC-01 и GATEWAY-01. Этот профиль делает прототипы совместимыми, но не объявляется аудированным публичным транспортом. E2EE пользователей остаётся отдельным неизменным слоем.

## C-06: внешний Companion API

Базовый стенд — USB Serial Companion. BLE является дополнительным адаптером, не требованием первой приёмки. Опора: MeshCore commit `d2096bd90e65cd5213e612811eda0bc214e1ab1c`, команды channel data `0x3E`, receive `0x1B`, предел data 165 байт. Реальная прошивка/плата и поддержка промежуточного repeater должны быть записаны в отчёте стенда. [Companion API](https://docs.meshcore.io/companion_protocol/), [проверенные константы](https://github.com/meshcore-dev/MeshCore/blob/d2096bd90e65cd5213e612811eda0bc214e1ab1c/src/MeshCore.h).

Один активный command-response обмен на serial connection; unsolicited events разбираются отдельно. Успешный local send не равен radio delivery. Размер host frame не заменяет radio limit. Ошибка размера постоянна: firmware error, вызванная слишком большим payload, не должна маскироваться бесконечными попытками «освободить очередь».

Не использовать public/default MeshCore channel для стенда Spora; provision отдельный ключ. Для PoC `data_type=0xFFFF` и magic Spora, перед публикацией нужен выделенный app ID. Значение path_len декодируется по версии MeshCore, не как произвольное число байт. Полученный показатель пути не является готовым обратным маршрутом. [Правила app ID](https://docs.meshcore.io/number_allocations/), [формат пути](https://docs.meshcore.io/packet_format/).

Ни KISS, ни MULTIPART не считаются готовой заменой данному протоколу. Для альтернативного carrier нужен adapter и те же проверочные сценарии; сам wire Spora не меняется молча.

## Локальный интерфейс Gateway ↔ Radio Adapter

В L0 это модули одного процесса с общим транзакционным store. `tx` ниже — транзакция этого store, а не RPC. Вынос Adapter в отдельный процесс с отдельной БД требует нового контракта атомарности; нельзя сохранить прежнее обещание custody только последовательностью двух RPC.

| Вызов | Владелец реализации | Контракт |
|---|---|---|
| `capabilities()` | RADIO-01 | Возвращает wire_version=1, datagram_limit=165, bundle_limit=4096 и настроенные peer/link states; без секретов |
| `install_outbound(tx, peer_id, transfer_id, bundle_bytes, priority)` | RADIO-01 | Проверяет bundle и настроенного peer; записывает durable job в транзакцию Gateway; повтор тех же данных возвращает тот же job, изменение даёт конфликт; радио не вызывает |
| `cancel_outbound(tx, peer_id, transfer_id)` | RADIO-01 | Идемпотентно запрещает новые DATA attempts; не отзывает уже отправленные frames и не удаляет gateway spool |
| `accept_bundle(tx, authenticated_peer_id, transfer_id, bundle_bytes)` | GATEWAY-01 | Проверяет route/expiry/quota, сохраняет normalized spool + forward job либо возвращает типизированный REJECT; успешный результат — bundle digest, исходные accepted/expiry |
| `read_events(after_event_seq, limit)` | RADIO-01 | До 100 durable events по uint64 cursor: `peer_stored`, `radio_blocked`, `link_state_changed`; событие содержит peer_id/transfer_id, где применимо, и соответствующие проверенные факты |
| `consume_events(tx, through_event_seq)` | RADIO-01 | Продвигает consumer cursor в транзакции Gateway вместе с применением всех событий до этой позиции; не позволяет очистить ещё не применённые события |

`peer_id` — локальный ID настроенного peer из route table, не глобальный ID пользователя. `priority` имеет значения `interactive`/`control`; полномочия и нормализацию задаёт Gateway. Expiry берётся из bundle, отдельно его изменить нельзя. Результат `install_outbound` означает только создание задания; `peer_stored` появляется после проверки STORED от удалённого узла.

Передача наружу начинается только после commit spool + outbound job. Попытка и её nonce reservation учитываются долговременно до обращения к Companion; crash может израсходовать попытку без RF, но не разрешает повторно использовать counter или обнулить лимит. При окончании сборки Adapter вызывает `accept_bundle` в той же транзакции, что сохраняет replay progress и ACK outbox. STORED отправляется из этого outbox после commit. Ошибка store откатывает всю транзакцию и не даёт STORED.

Обработка `peer_stored` и продвижение local event cursor атомарны с обновлением gateway facts. Повтор события безопасен; events нельзя очищать до подтверждённого продвижения единственного Gateway consumer. События link state допускается объединять до сохранения, но custody facts — нет. Для таблиц jobs/events/replay предусматривается ограниченный storage budget; его исчерпание не должно приводить к ACK несохранённых данных.

## RadioBundle v1

Сериализация перед фрагментацией; все integer ниже big-endian.

| Offset | Размер | Поле |
|---:|---:|---|
| 0 | 1 | version = 1 |
| 1 | 16 | remote route_handle |
| 17 | 16 | delivery_id конечной relay-очереди |
| 33 | 8 | expires_at_ms |
| 41 | 4 | envelope_length |
| 45 | envelope_length | Непрозрачный route envelope |

Длина строго `45 + envelope_length`, envelope_length 1..4051. Нет trailing bytes. SHA-256 bundle вычисляется от всех байтов этой структуры. Transfer ID находится в каждом frame header, не дублируется в bundle. Gateway B разрешает route_handle только authenticated peer, связанному с radio link. Это не произвольная адресация сети.

## Ключи связи и AEAD

L0 использует стандартный ChaCha20-Poly1305 из проверенной библиотеки, не собственную реализацию примитива. Формат записи ниже является протоколом Spora и требует отдельной проверки интеграции. [RFC 8439](https://www.rfc-editor.org/rfc/rfc8439.html).

При физическом/локальном commissioning шлюзы получают **разные** случайные 32-байтовые ключи для A→B и B→A и разные 8-байтовые link_id. Один key используется только с одним link_id, одним отправителем и этим направлением. Ключи не выводятся из публичных ID и не совпадают с MeshCore channel key. У принимающего шлюза link_id однозначно связан с peer, ключом и разрешёнными route handles.

Nonce: 4 нулевых байта, затем 8-байтовый counter big-endian. Counter начинается с 1 и никогда не повторяется под тем же key. Перед выдачей counters sender транзакционно резервирует блок из 1024 значений на диске. После crash неиспользованные значения блока пропускаются. Перед исчерпанием uint64 требуется новый ключ/link_id; wrap запрещён.

Link keys не восстанавливаются вместе со старым snapshot счётчика. После восстановления backup или клонирования узла выполняется новое commissioning. Нельзя копировать live key/counter state на два активных sender. Статический PSK-профиль не предоставляет forward secrecy сам по себе; компрометация gateway не раскрывает внутреннюю E2EE переписку, но раскрывает видимую этому звену оболочку.

## Frame v1

Channel data содержит `header || ciphertext || tag`. Header — 44 байта; tag — 16. `AAD = ASCII("SPORA-MESH-LINK-V1") || 0x00 || header`. AEAD plaintext не больше 105 байт, поэтому frame не больше 165.

| Offset | Размер | Поле |
|---:|---:|---|
| 0 | 2 | magic = hex 53 50 (SP) |
| 2 | 1 | wire_version = 1 |
| 3 | 1 | frame_type |
| 4 | 8 | link_id данного направления |
| 12 | 8 | counter |
| 20 | 16 | transfer_id |
| 36 | 2 | fragment_index |
| 38 | 2 | fragment_count |
| 40 | 4 | bundle_length |
| 44 | variable | ciphertext |
| final 16 | 16 | authentication tag |

Unknown version/type/link, неправильная длина или AEAD failure: drop, агрегированный счётчик ошибки; не выдавать неаутентифицированный ответ. Decode bounds проверяются до выделения памяти по входным размерам. После AEAD нужна semantic validation: корректная криптографическая метка не делает неверный заголовок валидным.

### Типы

| frame_type | fragment_index | AEAD plaintext |
|---:|---:|---|
| 1 DATA | 0..fragment_count-1 | Последовательный фрагмент RadioBundle |
| 2 PROGRESS | 65535 | Bitmap полученных DATA fragments |
| 3 STORED | 65535 | SHA256(bundle):32 + accepted_at_ms:8 + expires_at_ms:8 |
| 4 REJECT | 65535 | reason:uint16 |

Для всех типов bundle_length 46..4096, fragment_count=`ceil(bundle_length/105)`, 1..40. У DATA все фрагменты кроме последнего ровно 105 bytes; последний — точный остаток. У PROGRESS длина bitmap=`ceil(fragment_count/8)`, бит `i % 8` младшим битом в байте `i // 8`; неиспользованные биты равны нулю. PROGRESS не подтверждает долговременность.

ACK header отражает descriptor исходного transfer, но link_id/counter относится к обратному направлению. STORED имеет plaintext ровно 48 bytes; digest и expiry обязаны совпадать с отправленным bundle, `0 <= accepted_at_ms < expires_at_ms <= 9007199254740991`. Подмена descriptor или digest не останавливает повторы. STORED означает spool commit B, не receipt Relay и не доставку клиенту.

REJECT reasons: 1=EXPIRED, 2=QUOTA_EXCEEDED, 3=INVALID_BUNDLE, 4=ROUTE_DENIED, 5=IDEMPOTENCY_CONFLICT, 6=TEMPORARILY_UNAVAILABLE. Ответы 2/6 допускают задержанный повтор в рамках оставшегося бюджета. Остальные постоянны. Разглашать сведения о неизвестном route неавторизованному link нельзя.

## Сборка, replay и crash

Replay window — 2048 counters для каждого inbound link_id: durable high watermark и bitmap. Проверенный новый counter вместе с fragment/state фиксируется атомарно перед ответом, зависящим от его приёма. Повтор уже принятого counter не применяется. Новый retry посылается с новым counter и поэтому не подавляется по идентичности предыдущего frame. Очень запоздалые counters за окном отбрасываются; sender может повторить нужный фрагмент свежим counter в пределах бюджета.

Reassembly key: `(peer, transfer_id)`. Descriptor одного transfer immutable. Другая длина, число фрагментов или другое содержимое того же index — конфликт. Успешная AEAD аутентифицирует соседний gateway, а не конечного автора сообщения. Число partial assemblies и размер каждого ограничены до alloc. Partial timeout удаляет неполные данные без custody promises.

После полной сборки B валидирует bundle, route scope и expiry. Spool record + forwarding job + полный bundle digest + replay progress фиксируются одной транзакцией. Только затем создаётся STORED. После restart повтор любого DATA для уже сохранённого transfer может вызвать повтор STORED с новым outbound counter. Tombstone и immutable fingerprint сохраняются до expiry+24h. Злонамеренный peer может лгать о custody; A всё равно держит собственную копию до срока.

При отказе B после partial PROGRESS, но до STORED A сохраняет весь bundle. PROGRESS используется для оптимизации короткого раунда, не для удаления исходных фрагментов. При отсутствии STORED новый раунд переуточняет progress либо повторяет все fragments, не предполагая вечного хранения partial на B.

## Планировщик L0

- Airtime budget задаётся оператором для выбранного радио/места. Без заданного бюджета TX выключен. Burst и долгосрочный лимит действуют одновременно; очередь не сбрасывает их после reconnect/restart.
- Control и интерактивный текст получают соответственно 25% и 75% локального бюджета; незанятую долю можно занимать, но не вытеснять активный класс навсегда. Равноправные источники обслуживаются round-robin. Protocol ACK не порождает ACK на ACK.
- DATA допускает максимум 4 попытки на fragment за lifetime transfer, включая первоначальную. Интервал не меньше max(30 секунд, 3 × оценка round-trip с очередью) плюс jitter 0..5 секунд. Наличие airtime budget проверяется независимо.
- После исчерпания radio budget transfer остаётся stored/blocked до срока; возможен разрешённый IP-путь. Новый радио-бюджет — явная новая попытка пользователя с новым transfer_id, тем же logical message и тем же relay delivery_id/expiry, под общей квотой. Автоматически создавать новые ID ради обхода лимита нельзя.
- Предпочитаем известный direct radio path. Flood discovery имеет отдельный малый бюджет и не запускается для каждого фрагмента. Обратный путь проверяется отдельно.

Радиоэффективность измеряется для полного E2EE envelope, handshake и PQ updates. Нельзя пропускать обязательное crypto-сообщение или уменьшать безопасность, чтобы уложиться в 4051 byte. Слишком большой необходимый обмен ожидает IP/сопряжения с явным статусом.

Интероперабельность проверяется по [fixtures.json](fixtures.json): valid frame, заголовок, nonce, AAD, AEAD ciphertext/tag, bundle и отрицательные случаи. Аппаратная приёмка — [AC-10–AC-15, AC-17](../../team/acceptance.md).
