# Сценарий с HTTP и отдельными процессами

Команды ниже выполняются из корня репозитория после сборки. Только искусственный текст; `demo-data` можно заменить новым каталогом. В Windows `target/debug/spora` замените на `.\target\debug\spora.exe`. `relay-serve` занимает свой терминал; остальные команды выполняются в другом. Для этого сценария используйте новый каталог, отличный от каталога уже выполненной команды `demo`.

```sh
target/debug/spora relay-init --directory demo-data/relay
target/debug/spora relay-serve --directory demo-data/relay --listen 127.0.0.1:7780
```

Создайте четыре независимых store. Owner IDs ниже — публичные идентификаторы сценария, не ключи:

```sh
target/debug/spora init --profile demo-data/alice --label Alice --owner aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa --test-only
target/debug/spora init --profile demo-data/bob-phone --label Bob-phone --owner bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb --test-only
target/debug/spora init --profile demo-data/bob-laptop --label Bob-laptop --owner bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb --test-only
target/debug/spora init --profile demo-data/alice-sync --label Alice-sync --owner aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa --test-only
target/debug/spora pair --sender demo-data/alice --recipient demo-data/bob-phone --recipient demo-data/bob-laptop --sync demo-data/alice-sync --relay-config demo-data/relay/relay.json --conversation cccccccccccccccccccccccccccccccc
target/debug/spora send --profile demo-data/alice --conversation cccccccccccccccccccccccccccccccc --text "Synthetic hello" --request-id dddddddddddddddddddddddddddddddd
target/debug/spora step --profile demo-data/alice dispatch
target/debug/spora status --profile demo-data/alice
```

На этом месте `relay_stored_copies=1` у каждого адресата, но `device_applied=false`. Число 1 — одна копия на одном тестовом Relay, не независимое резервирование инфраструктуры.

```sh
target/debug/spora step --profile demo-data/bob-phone fetch
target/debug/spora step --profile demo-data/bob-phone consume
target/debug/spora relay-status --directory demo-data/relay
```

Payload телефона удалён на Relay, копии ноутбука и sync-устройства ещё там. Теперь можно остановить Relay. Следующая команда работает без сервера и уже в новом процессе:

```sh
target/debug/spora step --profile demo-data/bob-phone apply
target/debug/spora status --profile demo-data/bob-phone
```

После возвращения Relay:

```sh
target/debug/spora step --profile demo-data/bob-phone dispatch
target/debug/spora step --profile demo-data/alice tick
target/debug/spora status --profile demo-data/alice
target/debug/spora step --profile demo-data/alice-sync tick
target/debug/spora step --profile demo-data/alice tick
target/debug/spora step --profile demo-data/bob-laptop tick
target/debug/spora step --profile demo-data/alice tick
```

Признак `device_applied` изменяется отдельно для каждого устройства. Receipt sync-устройства не выставляет `any_peer_applied`. Просмотр status не создаёт read receipts.

## Воспроизводимые точки аварии

`send` и `step` принимают `--crash-at`: `before-send-commit`, `after-send-commit`, `before-inbox-commit`, `after-inbox-commit`, `after-put-ack`, `after-consume-ack`, `before-apply-commit`, `after-apply-commit`. При совпадении процесс немедленно выходит с кодом 86 без Rust destructors. Незавершённая транзакция откатывается SQLite; committed запись остаётся. Это тест process crash, не отключения питания.

```sh
target/debug/spora step --profile demo-data/bob-phone consume --crash-at after-consume-ack
```

Такую точку надо использовать на новой ещё не consumed копии. Повтор consume после crash выполняется после истечения lease 30 секунд. `--now-ms` даёт fake clock только для тестовых client workers; HTTP Relay использует собственные реальные часы. Для полностью детерминированного fault harness используется `--relay-db PATH` и локальный адаптер. Не передавайте произвольный fake clock в HTTP-сценарий, где часы клиента и сервера должны согласовываться.

Приёмка покрывает отдельные случаи: restart при сохранённой серверной копии; подтверждённое удаление payload; потерю ответа PUT/consume; crash до/после apply; CAS одного устройства; конкурирующие одинаковые request IDs. См. [отчёт](verification.md).
