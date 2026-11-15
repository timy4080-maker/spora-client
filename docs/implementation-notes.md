# Границы реализации этапа 2

Базовый контракт: Spora v0.1.1, commit `79261aef962f900eaf11c07cc58b6d3659859f17`. [Замороженный пакет](../specification/docs/contracts/v0.1/README.md) хранится отдельно от исходников реализации. Первый этап в исходном репозитории не изменён.

## Транзакции и восстановление

Send готовит разные ciphertext/state для всех device sessions на snapshot. Один `BEGIN IMMEDIATE` проверяет sender sequence, recipient set и revisions всех сессий, затем сохраняет operation, snapshot, request dedup, state, envelopes и outbox. CAS любого устройства откатывает всё. Worker не имеет доступа к незаписанному плану.

TX1 проверяет page scope/digest/order/cursor и сохраняет весь inbox + consume jobs + cursor. При превышении квоты страница откатывается целиком. Consume выполняется отдельно после commit. TX2 проверяет binding, canonical CBOR, expiry и dedup, сохраняет session delta, projection, digest result и receipt outbox атомарно. Ошибка схемы уже аутентифицированной operation продвигает состояние и фиксирует rejection без delivery receipt. Ciphertext, не прошедший тестовую аутентификацию, состояние сессии не меняет.

Outbox и consume jobs имеют persistent lease 30 секунд. После restart истёкшие leases возвращаются в работу; повтор использует исходные bytes/ID/expiry. Backoff использует full jitter 0..min(30 секунд, 1 секунда × 2^(attempt−1)) и ждёт не меньше серверного retry_after_ms. Максимум — 16 зарезервированных попыток, затем stopped с RETRY_BUDGET_EXHAUSTED. `step` выполняет конечное число заданий; постоянный фоновый daemon не требуется для этого стенда.

Apply сканирует БД независимо от cursor и consume. Pending key/suite и quarantine не вытесняются по возрасту или квоте. Для карантина нужен явный retry. Уже применённый ciphertext обрабатывается по session-scoped digest cache без повторного использования тестового receive counter; cached rejection остаётся rejection. Logical dedup scoped по contact/conversation/message. Request, transport, logical и digest dedup — разные таблицы.

## Хранение и лимиты

SQLite: WAL, synchronous FULL, foreign keys, busy timeout 5000 ms, autocheckpoint 1000. Одна БД на профиль. `user_version=1` и meta schema version проверяются при открытии; более новая версия отклоняется. Пока существует только первоначальная миграция: совместимость upgrade с будущими схемами не проверялась.

По умолчанию live inbox ограничен 1024 записями / 8 MiB, outbox — 4096 записями. Main SQLite file ограничен 64 MiB через max_page_count, включая историю и индексы. Этот предел **не включает WAL, временные файлы и резерв свободного места файловой системы**. Отдельные бюджеты rejection/cache/index/reserve из полного C-02 ещё не реализованы. SQLITE_FULL/IO не дают продвинуть TX1 или удалить неприменённый envelope; обслуживание может потребовать освобождения ресурса. Завершённые transport/dedup records GC удаляет только после expiry+24h; историю автоматически не удаляет. UI journal сохраняет последние 1000 событий после `gc`, старый cursor вызывает JOURNAL_RANGE_LOST.

История дополнительно ограничена 4096 операциями / 16 MiB operation bytes, включая receipts. Admission внутри send/apply не допускает частичного commit; превышение возвращает QUOTA_EXCEEDED с указанием history budget. FULL и постоянные IO/corruption не выдаются за deferred. Использование и лимиты видны в status. [Решения по ревью](review-resolution.md) описывают восстановление и новые проверки.

Повтор существующего receipt резервируется в транзакции, использует прежние bytes/ID, cooldown 1 секунду и максимум 8 network attempts для этого job. После expiry новый receipt автоматически не создаётся. Полные общие бюджеты по источнику/контакту/радио — последующая работа.

## Тестовая криптография и подготовка профилей

Synthetic provider — plaintext CBOR в JSON/base64 с HMAC-SHA256 и отдельным случайным ключом каждой пары устройств. HMAC проверяет только согласованность тестового стенда. Это не шифрование и не реализация ratchet. Provider state хранится без шифрования; test-keystore служит маркером согласованного открытия, не KEK/защитой at rest. Потеря или подмена test-keystore блокирует открытие и consume без генерации замены.

Есть staged prepare/wrap/decrypt и атомарный per-device commit. Нет реальной библиотеки, prekeys, shared provider write sets, control-only обмена и durable dependency graph из полного C-02. Эти части должны быть добавлены и проверены на SEC-01 spike до замены synthetic provider. Рабочий provider нельзя просто подключить к этому test-only профилю.

Форма следующего порта предложена в [PreparedPlan](prepared-plan-proposal.md). Тестовое окно принимает unseen counters в диапазоне max(1, high−255)..high+256, затем сохраняет последние 256 позиций; никаких криптографических skipped keys здесь нет.

Pair — локальная операторская подготовка лабораторного стенда, не авторизация устройств. Два устройства Bob создаются с общим owner ID, но независимыми профилями/ключами/сессиями/очередями. Own-sync имеет owner Alice и не даёт delivered контакту Bob. Изменение/отзыв списка устройств и безопасный history transfer не реализованы. При прерывании многопрофильной подготовки используйте новый явно созданный стенд; распределённой транзакции между профилями нет.

Обычное повторное открытие актуальной DB поддерживается. Restore/import backup отсутствует; `block-restore` явно блокирует известный старый профиль. Скрытое клонирование/rollback не обнаруживается — SEC-02/G-RECOVERY не закрыт. Шифрование всей БД, hardware keystore и power-loss гарантии также не заявляются.

## Тестовый Relay и wire

Реализованы основные `/v1` формы PUT/page/consume и provisioning, generation, capability separation, monotonic seq, payload deletion/tombstones и идемпотентность. Listener — только loopback; transport не принимает hostname, внешний IP, credentials в URL и redirects. Ответы помечены `X-Spora-Test-Only`. Это не RELAY-01: нет production TLS/trust-anchor validation, suspend, полного server maintenance/GC и C-08 эксплуатации. Единственный локальный Relay не доказывает независимость операторов.

Capabilities сохраняют wire `contract_version=0.1.0`: таков const в опубликованной схеме baseline v0.1.1; верхние metadata пакета — 0.1.1. Это явно зафиксированное наследование baseline, не объявление нового HTTP формата.

ApplicationOperation v1 использует deterministic CBOR map с целыми ключами, проверкой полного roundtrip canonical encoding, отказом на duplicate/unknown keys, invalid UTF-8, tags, indefinite items, лишние bytes и неканоничные integers. Поддерживаются text и applied/read receipt decode; команда отправки read receipt пока отсутствует, status не имеет таких побочных эффектов.
