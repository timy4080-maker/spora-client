# Spora Client L0

Минимальный запускаемый клиент и доставка: CLIENT-01 / DELIVERY-01, этап 2. Это отдельный Git-репозиторий реализации. Спецификация зафиксирована из Spora v0.1.1, commit `79261aef962f900eaf11c07cc58b6d3659859f17`; её автономная копия находится в [specification](specification/README.md).

**Только синтетические данные.** Provider не шифрует текст: он переносит CBOR в читаемой тестовой упаковке с HMAC для проверки независимых ключей и адресатов. Нет Signal, FS/PCS, защиты истории на диске или безопасного восстановления backup. Профиль создаётся только с `--test-only`, HTTP работает только с числовыми loopback-адресами, другие provider IDs не принимаются.

## Быстрый запуск

Требуется Rust 1.100.0 и C toolchain для bundled SQLite. Версия Rust зафиксирована в `rust-toolchain.toml`, зависимости — в `Cargo.lock`.

```sh
cargo build --workspace --locked
cargo test --workspace --locked
cargo run --locked -p spora-cli -- demo --directory demo-data
```

В подготовленном Windows-окружении без Visual Studio используется установленный LLVM-MinGW и Rust gnullvm:

```powershell
Set-Location C:\projects\spora-client
.\scripts\cargo-local.ps1 build --workspace --locked
.\scripts\cargo-local.ps1 test --workspace --locked
.\target\debug\spora.exe demo --directory demo-data
```

Демонстрация создаёт Alice, два устройства Bob и отдельное sync-устройство Alice. Показывает три снимка: Relay сохранил копии; телефон обработал сообщение после consume и повторного открытия БД; все устройства обработали свои копии. В первом снимке `relay_stored_copies=1`, но `device_applied=false`. Данные сохраняются в указанном каталоге. Повторный запуск требует нового каталога; существующий профиль команда не перезаписывает.

`demo` использует локальный файловый адаптер тестового Relay. Реальный HTTP и отдельные процессы проверяются тестом `cli_http_roundtrip_over_real_loopback_and_restart`; ручной сценарий описан в [инструкции HTTP-стенда](docs/http-lab.md).

## Команды клиента

| Команда | Назначение |
|---|---|
| `init --profile PATH --label NAME --test-only [--owner ID]` | Новый тестовый профиль и SQLite store; owner объединяет устройства одного участника |
| `pair --sender PATH --recipient PATH ... --sync PATH ... --relay-config FILE --endpoint URL` | Локальная тестовая выдача независимых сессий и маршрутов; возвращает conversation ID |
| `send --profile PATH --conversation ID --text TEXT --request-id ID --expires-at-ms N` | Сохранить сообщение, изменения всех сессий и outbox одной транзакцией |
| `step --profile PATH dispatch` | Отправить сохранённые конверты; сохранить факты Relay ACK |
| `step --profile PATH fetch` | Сохранить страницу, cursor и consume jobs одной транзакцией, без consume |
| `step --profile PATH consume` | Идемпотентно удалить уже сохранённые серверные копии |
| `step --profile PATH apply` | Обработать локальный inbox и атомарно создать подтверждения; сеть не требуется |
| `step --profile PATH tick` | Один ограниченный проход всех workers, включая отправку receipts |
| `status --profile PATH` | Согласованный снимок истории, очередей и фактов по каждому устройству |
| `events --profile PATH --after N` | Журнал UI; устаревшая граница даёт JOURNAL_RANGE_LOST |
| `cancel --profile PATH --message ID` | Остановить новые отправки; поздний device receipt остаётся отдельным фактом |
| `retry-quarantine --profile PATH` | Явно вернуть карантин в обработку после диагностики |
| `retry-source --profile PATH --source ID` | Возобновить источник, приостановленный после постоянной ошибки страницы; ID виден в status.source_health |
| `limits`, `gc`, `block-restore` | Лимиты, безопасная очистка завершённых записей, блокировка известного restore |

Повтор `request_id` должен иметь те же conversation/text/expiry. Он возвращает прежнее сообщение; другие поля дают IDEMPOTENCY_CONFLICT. Если expiry не указан, команда вычисляет его от текущего времени — для повторяемого запроса передавайте сохранённый `expires_at_ms` явно. Каждый процесс заново открывает store: серверная доступность, результат прошлого fetch и память прошлого процесса для `apply` не нужны.

## Структура

- `crates/spora-core`: SQLite, строгий ApplicationOperation CBOR codec, staged provider port, per-device send plan, inbox, consume, delivery facts и журнал.
- `crates/spora-synthetic`: отдельный тестовый provider; независимый ключ/состояние каждой пары устройств, ограниченное окно тестовых счётчиков.
- `crates/spora-cli`: CLI, loopback HTTP adapter, Axum test Relay и локальная выдача тестовых сессий.
- `crates/spora-cli/tests/flows.rs`: executable сценарии, включая дочерние процессы с exit 86 между commit и ACK.
- `docs/verification.md`: фактически выполненные проверки и незакрытые границы приёмки.

Полная реализация RELAY-01, рабочая криптография SEC-01, control/dependency graph выбранной библиотеки, Gateways/MeshCore, production TLS, управление устройствами и SEC-02 в этот этап не входят. Здесь реализовано и проверено подмножество контрактов для синтетического IP-стенда, а не полная готовность всех C/AC/gates. [Точные границы](docs/implementation-notes.md).

Изменения после ревью: [решения F1–F9 и R6](docs/review-resolution.md). `fetch` возвращает saved/deferred/stopped и результаты по каждому source; `status` показывает бюджеты истории, receipt_operations и path errors. Новые параметры `limits`: `--history-rows` и `--history-bytes`. Код по-прежнему распространяется без добавленной лицензии по решению владельца.
