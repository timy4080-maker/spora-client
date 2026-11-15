# C-01 / C-02: Client Core, Crypto Provider и Delivery

Владельцы: CLIENT-01, SEC-01, DELIVERY-01. Это локальные интерфейсы с типизированными значениями, не публичный HTTP для управления ключами. UI не получает raw secret keys. Каждый запрос и событие привязан к локальному профилю.

## C-01: UI ↔ Core

| Метод | Вход | Выход / смысл |
|---|---|---|
| `send_text` | `request_id:Id`, `conversation_id:Id`, `text:string`, `expires_at_ms:Time` | `message_id:Id`, `local_state=queued`; только после durable commit |
| `cancel_send` | `message_id:Id` | Прекратить новые попытки; уже переданные копии не отзываются |
| `get_message` | `message_id:Id` | Текст, локальное состояние и отдельно факты доставки по адресатам; без изменения read state |
| `mark_read` | `message_id:Id` | Идемпотентно отметить прочтение; E2EE read receipt только при разрешающей политике |
| `get_snapshot` | — | Согласованный снимок доступного UI состояния, `snapshot_seq` и `journal_base_seq` |
| `subscribe` | `after_local_event_seq:U64String` | События после указанной границы либо `JOURNAL_RANGE_LOST` |
| `import_contact` | Проверенное SEC-01 приглашение | Contact handle либо ошибка; неподдерживаемая версия не интерпретируется эвристически |

`request_id` дедуплицируется в пределах профиля до expiry+24h. Повтор неизменного запроса возвращает исходный message_id; другие поля с тем же ID — конфликт. До установления crypto session возможен отдельный видимый draft/pending-key; `send_text` не выдаёт queued без сохранённого задания. В L0 лимит текста 4096 UTF-8 bytes; radio eligibility определяется размером готового конверта, не длиной текста. Пустой текст запрещён.

События UI: `message_queued`, `path_fact_changed`, `message_received`, `recipient_delivered`, `recipient_read`, `send_expired`, `send_cancelled`, `security_attention_required`. Каждое содержит local_event_seq и scope локального профиля, без секретов. Message events содержат message_id; `security_attention_required` содержит `{scope: profile|contact|message, ref, reason}` и message_id только для scope=message. UI notification после commit; повтор события UI не должен вызывать повтор send.

`journal_base_seq` — первая доступная запись журнала. Если `after_local_event_seq < journal_base_seq - 1`, Core возвращает `JOURNAL_RANGE_LOST`, а UI получает новый snapshot и подписывается после `snapshot_seq`. Снимок и его граница читаются согласованно; GC между snapshot и subscribe даёт тот же явный отказ и повтор синхронизации. Лимит журнала документируется, молчаливый пропуск событий запрещён. `mark_read` сохраняет read state и необходимый receipt plan/outbox атомарно; повтор не размножает receipts.

## Модель логической операции

Внутренний ApplicationOperation v1 кодируется deterministic CBOR по core deterministic encoding RFC 8949: map с целыми ключами, без float, tags, duplicate keys, indefinite lengths и invalid UTF-8. Строгий отказ при duplicate keys/invalid UTF-8 — правило Spora; выбор generic decoder сам по себе его не обеспечивает. Это содержимое **внутри E2EE**, не новый криптографический wire format библиотеки. [RFC 8949](https://www.rfc-editor.org/rfc/rfc8949.html#section-4.2). Межреализационные ApplicationOperation vectors остаются обязательной поставкой CLIENT-01/SEC-01 до интеграции; текущие fixtures проверяют HTTP и radio, не этот codec.

| CBOR key | Поле | Тип |
|---:|---|---|
| 0 | version | uint, строго 1 |
| 1 | kind | uint: 1=text, 2=delivery_receipt |
| 2 | message_id | bytes(16), случайный ID операции |
| 3 | conversation_id | bytes(16), известен только участникам |
| 4 | sender_device_alias | bytes(16), контактный псевдоним устройства, привязан к authenticated session |
| 5 | device_generation | bytes(16) |
| 6 | sender_seq | uint64, в пределах conversation/device_generation |
| 7 | deliver_before_ms | uint64 в пределах Time |
| 8 | content | text либо receipt map ниже |

Receipt map: key 0=`original_message_id:bytes(16)`; 1=`receipt_kind:uint` (1=durably applied, 2=read). Устройство-автор берётся из проверенного session binding и sender_device_alias, а не из неподтверждённого текста. Receipt не вызывает следующий receipt. Его собственный срок задаётся при создании; он может сообщать о доставке операции, срок отправки которой уже закончился.

Входящий text принимается только при `now_ms <= deliver_before_ms + 30_000`; после этой границы он не применяется как новое сообщение. Допуск относится только к часам при входящей проверке. Для исходящего text `deliver_before_ms = expires_at_ms` всех его маршрутных копий; срок и запас при отправке определены в [инвариантах](invariants.md). Dedup records для message_id хранятся минимум до deliver_before_ms+24h. Записи истории могут жить дольше. Повтор одинакового message_id с другим аутентифицированным содержимым — security conflict, не last-write-wins.

Область входящего logical dedup — `(local_profile, authenticated_contact, conversation_id, message_id)`. Устройства одного контакта не могут заменить уже принятую операцию другим содержимым; чужой контакт не может зарезервировать её ID. Conversation и device binding проверяются до обращения к этому пространству имён. Receipt применяется только к исходящему сообщению в том же разговоре и к устройству из сохранённого recipient snapshot; неизвестная ссылка не создаёт delivered.

Первый UI не обещает одинаковый глобальный порядок на всех устройствах. Sender seq служит порядку/обнаружению пропусков в одном потоке; отсутствие предыдущего сообщения не блокирует хранение следующих. Время не определяет права и победителя конфликта.

## C-02a: Crypto Provider

```text
prepare_encrypt(provider_snapshot, authenticated_context, operation_bytes)
  -> {readiness: ready|pending, ciphertext?, read_set[],
      state_changes[], control_operations[], dependencies[]}
     | NEED_KEY_MATERIAL | UNSUPPORTED_SUITE

prepare_decrypt(provider_snapshot, authenticated_context, ciphertext)
  -> {operation_bytes?, authenticated_peer_device, read_set[], state_changes[],
      control_operations[], dependencies[]}
     | NEED_KEY_MATERIAL | INVALID_CIPHERTEXT | UNSUPPORTED_SUITE

wrap_for_route(route_snapshot, authenticated_destination, ciphertext)
  -> {route_envelope, read_set[], state_changes[]}

unwrap_from_route(route_snapshot, route_envelope)
  -> {ciphertext, read_set[], state_changes[]} | INVALID_CIPHERTEXT

describe()
  -> {provider_id, pinned_version, supported_suites, state_kinds,
      control_kinds, dependency_predicates, overhead_bounds}
```

Prepare не отправляет данные в сеть, не меняет живое состояние и не пишет секреты в логи. Commit выполняет Core через транзакционный adapter/CAS revision. Если выбранная библиотека требует собственные callbacks хранения, SEC-01 обязан доказать их совместимость с одной транзакцией Core; отдельная неатомарная БД библиотеки не считается решением.

`provider_snapshot` содержит выбранную device session и необходимые общие записи provider. `read_set` перечисляет ожидаемые revisions всех использованных записей, включая неизменяемые этим шагом identity/trust records и ожидание отсутствия записи; Core проверяет их при commit. `ready` требует ciphertext; `pending` сохраняет resumable intent и подготовленный control/state plan без готового text ciphertext. NEED_KEY_MATERIAL без плана означает ожидание внешнего материала, а не разрешение отправить скрытые побочные сообщения.

Это нормализованный API adapter, а не обещание таких методов у upstream. `state_changes` включает все записи, которые меняет библиотека: session/ratchet и skipped keys, использование/удаление prekeys, связанные identity/trust records и stateful route wrapping, если они нужны выбранному provider. Создание, обновление и удаление содержат `state_ref={kind, scope, id}`, `expected_revision` (либо ожидание отсутствия) и непрозрачный delta. Секреты остаются в Core store. Если несколько шагов меняют одну запись, adapter готовит их последовательно на общем staged snapshot и возвращает один согласованный итог; независимые deltas одной revision нельзя просто перезаписать друг другом.

Успешный decrypt может вернуть только служебный обмен без ApplicationOperation. Он не создаёт пользовательское сообщение или E2EE delivery receipt, но его state/control plan фиксируется атомарно. Ошибки библиотеки переводятся в классы таблицы приёма; unknown exception не превращается в INVALID_CIPHERTEXT.

В `authenticated_context` входят peer binding, назначение операции, версия и запрет downgrade. Точные cryptographic suite IDs, библиотека и session initiation — результат SEC-01. Он также определяет связывание идентичности/приглашения, prekey ownership, device list и overhead, а не оставляет эти решения серверу Relay.

Обёртки разных relay routes не должны раскрывать один общий внешний ID или байтово одинаковый ciphertext. Выбор механизма — SEC-01; транспортные команды не изобретают свою криптографию. Route envelope после подготовки сохраняется; повтор одного delivery_id использует те же байты.

## C-02b: атомарная отправка и доставка

Core фиксирует recipient snapshot: для каждого адресата `{contact_binding, device_id, device_generation, session_id, session_generation, expected_revision, route_bindings[]}`, отдельно признак peer или own-sync; также revision авторизованного списка устройств. У каждого destination device собственные ключи и E2EE-сессия. Core вызывает prepare_encrypt отдельно для каждой такой сессии, включая own-sync. Один ciphertext или общий session key для всех устройств недопустимы. Несколько маршрутов одного устройства могут оборачивать его сохранённый E2EE ciphertext.

Route binding содержит `route_id, route_version, service_id, trust_anchor_id, operator_id, failure_domain`, конечные `queue_id, generation` и authenticated destination device; для Gateway также immutable route handle и привязку конечного получателя. Core выбирает только маршруты этого device/generation. Несовпадающий binding отвергает подготовку до commit, а перебор всех маршрутов профиля запрещён. Эти локальные сведения не добавляются во внешний envelope как общий ID.

### PreparedPlan и служебные зависимости

Результаты provider собираются в один типизированный `PreparedPlan`:

| Часть плана | Обязательное содержимое |
|---|---|
| Operation и snapshot | `request_id`, logical operation, выбранные message_id/sender_seq и expected revision потока sender_seq, recipient snapshot и revisions списка устройств/политики |
| `device_plans[]` | Device/session/generation binding, expected revision, отдельный ciphertext, ссылки на state changes и dependencies |
| `read_set[]` | Объединённые provider/route read sets; stale read, даже без записи в этот объект, отменяет весь commit |
| `state_changes[]` | Все согласованные session/prekey/identity/route changes с CAS, включая удаления |
| `route_plans[]` | Device binding, неизменный route snapshot, envelope, delivery_id, digest, expiry, ссылки на state changes и dependencies |
| `control_operations[]` | Локальный control_id, provider-defined kind, destination/session binding, сохранённые непрозрачные bytes, собственный срок, route plans и durable jobs |
| `dependencies[]` | ID зависимого элемента и prerequisite control_id, типизированный readiness predicate и допустимые transport constraints |
| Размеры | Измеренные bytes каждого envelope/control envelope, а также границы overhead из describe; radio eligibility учитывает все обязательные dependencies |

Служебные операции могут быть handshake/prekey exchange, подтверждения библиотеки или PQ updates; их фактический набор задаёт SEC-01 для pinned provider. Это отдельные protocol objects библиотеки, а не добавленные наугад kind в ApplicationOperation. Они проходят те же ограничения хранения, маршрута, retry и expiry; доставка не создаёт их самостоятельно.

Dependencies образуют ограниченный ациклический граф. Для каждого predicate adapter задаёт проверяемое условие: например, локальный durable commit достаточен для самодостаточного ciphertext либо требуется подтверждённое provider событие обмена. Core сохраняет evidence и изменение readiness; после restart граф восстанавливается из БД. Простой network write или relay/gateway ACK не означает готовность криптографической сессии. Использовать transport receipt как условие можно только при явно обоснованном SEC-01 правиле и проверке reorder/loss на выбранной библиотеке.

Если обязательный control envelope не помещается в radio budget, он и зависимые jobs ожидают разрешённый IP/другой допустимый путь с видимым `pending_dependency`; нельзя пропустить шаг, отключить PQ или выбрать запрещённый маршрут. Если зависимость требует ещё не полученных bytes, сохраняется resumable pending intent и необходимые control jobs/state; финальный text ciphertext создаётся только когда provider способен его подготовить. Pending intent не выдаётся за queued text. Исчерпание срока/окончательный отказ зависимости останавливает зависящие jobs с явной причиной; срок исходного сообщения не продлевается.

### Commit и dispatch

Подготовка работает на изолированном snapshot. В одной локальной транзакции Core проверяет все ожидаемые revisions (включая поток sender_seq, список устройств и route versions), резервирует именно выбранные в operation bytes message_id/sender_seq и request dedup, сохраняет operation/snapshot, **все** state changes, text/control envelopes, граф dependencies, budgets, outbox jobs и UI event. Нельзя подставить новый sender_seq после encrypt без повторной подготовки. Только после commit `send_text` возвращает queued для сохранённого text plan, а сетевой worker получает доступ к готовым jobs. Любой CAS conflict откатывает весь план для всех устройств; staged bytes не отправляются, подготовка повторяется на свежем snapshot. Успех подготовки одного device не разрешает частичный commit другого.

Recipient snapshot фиксирует целевые устройства и отдельно собственные устройства отправителя. Receipt своего sync-device не означает доставку собеседнику. Новый device не включается задним числом в исходный snapshot: история переносится отдельной операцией.

Delivery получает задания с `message_id` только локально, destination device, immutable delivery_id/envelope/expiry, разрешёнными маршрутами и политикой. Отдельные попытки имеют состояния pending/in_flight/backoff/stopped; факты хранятся независимо:

- relay_stored: непосредственный receipt Relay;
- gateway_stored / peer_reported_stored: соответствующий уровень инфраструктуры;
- device_applied / read: проверенный E2EE receipt.

Job хранит исходный route snapshot и проверяет поздний ACK по service/queue/generation/delivery_id/digest/expiry этого задания, а не по новой конфигурации route_id. Claim задаёт worker_id и lease; истёкший lease возвращает job в обработку после restart. Cancel и разрешение dispatch линеаризуются транзакцией: после cancel новые попытки не резервируются, уже начатая попытка может завершиться. Перед dispatch перепроверяются текущая политика и readiness dependencies; новый запрет останавливает попытку, не подменяя сохранённые endpoints/trust anchors.

Для повторного receipt cache и активные jobs перечитываются и резервируются внутри одной транзакции вместе с cooldown и бюджетами profile/contact/source/radio. Уникальность активного job задаётся по `(operation_id, destination_device, route_id, route_version)` для pending/in_flight/backoff. Пока receipt жив, повтор использует прежние envelope и delivery_id. В L0 автоматическое создание новой receipt operation после её expiry запрещено; длинный replay не возобновляет бесконечный обмен. Расширение этой политики требует отдельного согласования.

Два relay_stored считаются резервированием только для одного и того же destination device и действительно независимых операторов. Не суммировать две записи в одной failure domain. Радиопуть не обязан давать две копии; UI показывает фактический уровень, не блокируя доставку.

## Приём: durable inbox, consume и применение

Владение границей: CLIENT-01 отвечает за транзакции, хранение и apply; DELIVERY-01 — за fetch и consume jobs; SEC-01 — за типизированные результаты provider и совместимость его state с транзакцией. Это контракт для будущей реализации, а не подтверждение её готовности.

**TX1 — приём страницы.** Для каждого источника `(service_id, queue_id, generation)` Delivery проверяет ответ и передаёт Core страницу вместе с ожидаемым текущим cursor. Core в одной транзакции проверяет cursor, сохраняет каждый envelope и его исходные receipt/digest/expiry и source binding, создаёт для каждой копии durable consume job `(service_id, queue_id, generation, delivery_id)` и записывает `next_after`. Уникальность source binding и delivery_id обеспечивает идемпотентность; несовпадение неизменных данных останавливает обработку источника и требует диагностики. Пустая страница также может продвинуть cursor. При конфликте cursor страницу перечитывают от актуального значения. До успешного commit ни cursor, ни consume для этой страницы не продвигаются. Если страница целиком не помещается в бюджет, TX1 откатывается целиком; клиент может запросить меньший limit без пропуска записей.

**Независимое восстановление.** После TX1 отдельный worker сканирует durable consume jobs и повторяет тот же consume на исходном сервисе и generation с исходным delivery_id. Потерянный ответ и crash после 204 разрешаются повтором; только полученный 204 завершает job. Ошибки авторизации, generation mismatch и прочие постоянные отказы останавливают job с диагностикой, а не удаляют inbox. Параллельно отдельный apply worker сканирует inbox после каждого restart независимо от fetch и результата consume. Сетевой consume не означает успешный decrypt или apply; его callback в памяти не является очередью восстановления.

**TX2 — применение одной копии.** Worker выполняет unwrap/decrypt через staged provider и проверяет binding, тип, expiry и logical dedup. При валидной операции одна транзакция с CAS ожидаемых revisions сохраняет все соответствующие session/route deltas, operation и её проекцию, dedup и outbox E2EE receipt, а также помечает inbox применённым. Уведомление UI и отправка receipt возможны только после commit. При повторе уже применённого ciphertext проверенный кэш digest/результата позволяет повторить сохранённый receipt без повторного использования ratchet keys; неподтверждённый digest не резервирует message_id. Receipt не создаётся для неуспешного применения.

TX2 включает полный write set provider, control operations/dependencies и подготовку receipt по тем же правилам PreparedPlan; общие изменения от decrypt и encrypt receipt последовательно объединяются на staged snapshot. Если receipt пока требует обмена ключами, TX2 сохраняет durable receipt intent и необходимые controls, а worker завершает его после readiness. Служебный decrypt без ApplicationOperation фиксирует только проверенный provider plan и статус inbox. Для crypto-valid/app-invalid фиксируются необходимые state changes и обязательные protocol controls, но не E2EE application receipt. SEC-01 задаёт, какие успешные route/provider changes допускается фиксировать при каждом типизированном отказе; при неуспешной аутентификации внутреннего ciphertext session delta не фиксируется.

| Результат обработки | Durable действие и повтор |
|---|---|
| CAS conflict | Откатить весь TX2 и отбросить staged result; повторить с актуальным snapshot. |
| Временная локальная ошибка, включая storage unavailable | Откатить TX2; сохранить исходный inbox для retry с backoff. При невозможности записать статус существующая durable запись остаётся доступной для сканирования после restart. |
| Неизвестная внутренняя ошибка | Не считать вход невалидным: сохранить envelope в карантине с ограниченной диагностикой без секретов и без автоматического удаления; остановить автоматические повторы до диагностики или явного разрешения retry. Если запись карантина не удалась, исходный inbox остаётся доступным после restart. |
| `NEED_KEY_MATERIAL` | Сохранить envelope в pending до появления материала или явной разрешённой процедуры; отсутствие ключа не доказывает невалидность. |
| `INVALID_CIPHERTEXT` или `UNSUPPORTED_SUITE` | Не фиксировать session delta и не выпускать receipt. INVALID_CIPHERTEXT допускает bounded rejection по digest; UNSUPPORTED_SUITE сохраняется как ожидающий совместимого provider либо явного решения владельца, поскольку обновление может сделать его обрабатываемым. |
| Аутентифицированная, но невалидная или просроченная application operation | Атомарно зафиксировать предложенный session delta и bounded rejection по digest; не применять operation, не резервировать logical message_id и не выпускать receipt. При CAS conflict повторить с актуальным snapshot. SEC-01 проверяет это на выбранной библиотеке, включая skipped keys. |

**Admission и GC.** Реализация задаёт документированные отдельные лимиты в байтах и записях для live inbox (включая pending и карантин), rejection/digest cache, outbox, индексов и резерва свободного диска; учитывает накладные расходы и место для необходимых транзакций. При отсутствии места для всей TX1 остановить приём источника до commit, изменения cursor и consume новых копий, сообщить локальную диагностику и возобновить после освобождения ресурса. Нельзя вытеснять неприменённый envelope, включая pending и карантин, только ради соблюдения лимита, по возрасту или из-за ошибки: после consume он может быть единственной копией. Явное удаление владельцем — отдельное подтверждённое действие с указанием потери; автоматическая очистка допустима лишь после успешного применения либо подтверждённой классификации как невалидного входа и с соблюдением сроков dedup. Если bounded rejection/digest cache нельзя безопасно разместить без нарушения этих сроков, обработку соответствующего входа приостанавливают, сохраняя envelope, до освобождения места. Очистка не должна нарушать обязательства receipt outbox и dedup.

Scope проверенного digest cache: `(session_id, session_generation, authenticated_peer_device_binding, ciphertext_digest)` внутри отдельного store профиля. Он не подменяет request dedup, transport inbox dedup или logical dedup. После удаления cache повтор с уже удалённым ratchet key не обязан расшифровываться; один logical message_id этого не исправляет и не разрешает выдавать receipt по непроверенному digest.

При новом route update старые и новые маршруты перекрываются до подтверждения/срока. Не обнаруженный ещё отзыв не считается известным.

## Профиль, restart и восстановление

L0 использует один store на профиль; `profile_id`, schema_version и kek_id хранятся в meta, материал KEK — за интерфейсом keystore. Открытие существующего профиля проверяет профиль/версию/ключ; отсутствие или несовпадение KEK блокирует криптографическую обработку и consume, а не генерирует замену. Создание профиля — отдельная процедура с восстанавливаемым состоянием initialization: keystore и БД не объявляются общей атомарной транзакцией без доказанного механизма. До согласованного завершения и проверки профиль неактивен.

Обычный restart восстанавливает актуальный committed store и jobs. Известный restore/clone старой БД или неопределённость её свежести блокирует продолжение сессий и consume. Старый snapshot нельзя открывать как действующий профиль даже на том же компьютере. Статический sidecar, случайный boot_epoch и обычное наличие ключа в keystore не доказывают свежесть. Защита от незаметного полного rollback не считается реализованной без доверенной опоры вне snapshot; транзакции и CAS её не обеспечивают.

До SEC-02 L0 не поддерживает импорт backup как live profile. Синтетический стенд можно явно пересоздать с новыми ключами/сессиями; это не восстановление. SEC-02 определит авторизацию нового поколения устройства, новые сессии, отзыв, отдельный перенос истории и проверки DB-only rollback/полного клона. Архив не активирует старый ratchet. Параметры хранилища и миграций — [ADR-0003](../../architecture-decision-0003-prototype-stack.md); эксплуатационная граница — [C-08](ops-and-security.md).

Готовность: [AC-01, AC-05, AC-07, AC-08, AC-17](../../team/acceptance.md). Начинать UI/DB/delivery можно с test provider; реальную переписку и публичный пилот — только после SEC-01.
