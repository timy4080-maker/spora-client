# Разбор ревью 15 ноября 2026

База ревью: `8841ada`. Изменения проверяются локально; удалённый CI ещё не запускался.

| Пункт | Решение |
|---|---|
| F1 | Retry только для SQLite BUSY/LOCKED (включая extended codes), IO Interrupted/WouldBlock/TimedOut. FULL возвращает QUOTA_EXCEEDED, CORRUPT/NOTADB — PROFILE_LOCKED. Такие ошибки возвращаются вызывающему без диагностической записи в неисправный store. Constraint при apply сохраняет envelope в quarantine. История имеет admission по rows/bytes; её переполнение требует действия оператора. Реальный SQLite FULL проверяется внутри send/apply. |
| F2 | Автор отозвал замечание во втором ревью. Сохраняется точное совпадение expiry. [Контракт интеграции](relay-integration.md) делает правило явным. |
| F3 | Fetch возвращает отчёт по каждому source. Quota/временный отказ не мешают следующим источникам; malformed page приостанавливает только свой source. Одна запись диагностики на источник в meta, одно событие при приостановке. `retry-source` снимает блокировку явно. |
| F4 | Окно counter ограничено снизу и сверху; digest в состоянии заменён набором счётчиков с чтением старого JSON. Старые счётчики за пределами окна отклоняются даже при неполном наборе. Это тестовый provider, не политика skipped keys SEC-01. |
| F5 | Исходящие receipts сохраняют recipients в TX2. `status.receipt_operations` показывает адресатов, route jobs, ошибки и relay facts. Receipts не подтверждаются рекурсивно, device_applied для них не обещается. |
| F6 | Остаётся открытым до SEC-01: подготовлено [предложение порта](prepared-plan-proposal.md). Runtime всё ещё поддерживает только синтетический session-only provider; это изменение порта и хранилища, а не замена реализации trait. |
| F7 | Display IO согласован с code(); journal_base_seq в snapshot/events — JSON integer; CBOR принимает весь uint64 sender_seq, включая 0. Собственный sender начинает с 1. |
| F8 | Добавлен CI Linux + Windows MSVC: fmt, clippy, locked tests, артефакт лога. LICENSE не добавляется по решению владельца. |
| F9 | Оба apply-пути перепроверяют состояние inbox в транзакции. Dedup-ветка commit_send явно завершает read transaction. |
| R6 (второе ревью) | Dispatch/consume: full jitter 0..min(30 s, 1 s × 2^(attempt−1)), минимум retry_after_ms, 16 попыток включая восстановленные leases. Затем stopped/RETRY_BUDGET_EXHAUSTED, сохранённые bytes/ID/expiry не меняются. HTTP adapter переносит серверный минимум в типизированную ошибку. |

История по умолчанию: 4096 операций / 16 MiB canonical operation bytes, включая входящие/исходящие receipts. Admission выполняется в той же транзакции: нехватка места для текста и ACK откатывает оба, sessions, sender sequence и outbox. `status` показывает использование и лимиты. `limits --history-rows ... --history-bytes ...` позволяет оператору изменить бюджет; автоматического удаления истории нет. Увеличение бюджета не повышает жёсткий предел SQLite 64 MiB и не заменяет управление свободным местом/WAL. Старые limits JSON получают новые значения по умолчанию.

Проверка FULL использует trigger с записью 64 MiB внутри настоящей SQLite-транзакции и действующий max_page_count. Проверены отсутствие частичного send, сохранность уже consumed inbox и повторный apply после удаления причины и reopen. Это не испытание физического исчерпания диска или потери питания.

Fetch также сохраняет per-source attempts/next_attempt_ms и соблюдает exponential jitter/retry_after после restart. В отличие от конечного outbox job, источник — постоянная подписка: временные отказы автоматически повторяются без общего предела числа запросов. Backoff одного источника не задерживает остальные; `retry-source` является явным операторским сбросом его задержки и диагностики.

Классификация использует [коды SQLite](https://www.sqlite.org/rescode.html) и поведение [max_page_count](https://www.sqlite.org/pragma.html#pragma_max_page_count).
