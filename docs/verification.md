# Проверка этапа 2 — минимальный клиент и доставка

Дата итоговой проверки: 15 ноября 2026 года. Проверяемый код — этот репозиторий; baseline контрактов — Spora `79261aef962f900eaf11c07cc58b6d3659859f17`. Это фактический запуск программы, а не перенос чисел тестов из прежнего обсуждения.

## Результат

Повторная проверка после ревью 15.11.2026: fmt и clippy `-D warnings` — PASS; 38 интеграционных сценариев и 2 unit tests — PASS. [Новый лог](verification/review-checks.txt) включает классификацию extended SQLite codes, реальный SQLITE_FULL в send/apply, history admission, per-source recovery, replay boundaries, receipt diagnostics, retry_after и конечный retry budget. Таблица ниже сохраняет свидетельство исходного этапа. CI Linux/Windows добавлен, но его удалённый запуск в этой сессии не заявляется.

| Проверка | Результат | Свидетельство |
|---|---|---|
| Rust formatting | PASS | `cargo fmt --all -- --check` |
| Clippy для workspace и tests | PASS | `cargo clippy --workspace --all-targets --locked -- -D warnings` |
| Executable сценарии | PASS, 29 tests | [Лог локального запуска](verification/local-checks.txt), [исходники тестов](../crates/spora-cli/tests/flows.rs) |
| Demo четырёх устройств | PASS | Relay ACK не выставляет device_applied; после отдельного apply телефона подтверждено одно peer-устройство, в конце — оба peer и own-sync |
| Самостоятельный Windows binary | PASS | `target/debug/spora.exe --help` и `demo` запущены без compiler PATH wrapper |
| Снимок baseline | PASS | Скопирован через `git archive` указанного commit; локальные ссылки и vectors проверены исходным validator; удалена конечная пустая строка в requirements-dev.txt |
| Git diff | PASS | `git diff --cached --check`; исходный репозиторий Spora не изменён |

Среда: Windows x86_64, Rust 1.100.0 (`0ef1bc386`), host `x86_64-pc-windows-gnullvm`, LLVM-MinGW `20261104`, bundled SQLite через rusqlite 0.42.0. Полный набор зависимостей закреплён Cargo.lock. Сборка/тесты на Linux, MSVC, потеря питания и удалённый CI в этом отчёте не заявляются.

## Связь с шестью пунктами этапа

| Требование | Реализация и проверка |
|---|---|
| Проект, БД, CLI | Три crate, schema version 1, WAL/FULL, явные create/open, CLI и сценарий HTTP; профиль без test-only не создаётся, отсутствующий ключ не подменяется |
| Тестовый provider | Отдельный пакет; публично обозначенная plaintext test envelope, три независимые пары ключей; чужая сессия и неверный route binding отклоняются |
| Сообщение и задание | Atomic send для всех peer/own-sync sessions, sender sequence, operation, request dedup и outbox; конфликт одного CAS откатывает все устройства, два concurrent запроса дают один результат |
| Inbox до consume | TX1 сохраняет всю страницу + cursor + jobs; malformed page и quota не меняют cursor; crash до commit не вызывает consume |
| Независимое восстановление | Separate fetch/consume/apply/dispatch commands; потерянные PUT/consume ACK, lease recovery, настоящий process exit до/после commit и restart после удаления серверного payload |
| Два устройства и семантика подтверждений | Peer phone/laptop + own-sync; отдельные очереди и scope tokens/generation; повтор request/ciphertext не размножает сообщения/receipts; Relay ACK, device_applied и own-sync различаются; поздний receipt не возобновляет cancelled send |

Для AC-05 выполнены **два разных** сценария. Первый перезапускает Client после inbox commit, пока серверная копия ещё существует, и продолжает без нового GET. Второй подтверждает отсутствие payload в Relay DB, переименовывает каталог Relay в offline и выполняет apply после временной ошибки и повторного открытия Client. Это доказывает независимость локального применения от серверной копии в проверенной модели process restart.

Также проверены crypto-valid/app-invalid и replay cached rejection; invalid authentication без session delta; pending key/suite и quarantine без вытеснения после consume; expiry и outgoing retention margin; bounded receipt reissue; неизвестный application receipt; read-only status и явный journal range lost; canonical CBOR golden vector, duplicate/noncanonical keys и invalid UTF-8. HTTP roundtrip выполняется через настоящий отдельный Relay-процесс на случайном loopback-порту, с последующим отдельным CLI-процессом apply.

## Повторение

```powershell
.\scripts\verify.ps1
```

Либо на настроенном Rust toolchain:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

Fault harness использует фиксированные logical clock значения, реальные SQLite-файлы во временных каталогах и процесс exit 86 без destructors. Случайные IDs/ключи не задают порядок инъекций. Repeated network requests сохраняют исходные envelopes/IDs; timeout/отказы задаются transport wrapper. Проверка SQLITE_FULL использует настоящий max_page_count, но не исчерпание физического диска. Power-loss, disk destruction и криптографический аудит не заявляются.

Полные AC-01–AC-19 и gates исходного пакета не объявляются пройденными. SEC-01, SEC-02, полноценный Relay/Gateway, радио, production TLS, read receipt generation и provider control/dependencies ещё требуют реализации. Точные отклонения ограниченного L0 приведены в [implementation-notes.md](implementation-notes.md).
