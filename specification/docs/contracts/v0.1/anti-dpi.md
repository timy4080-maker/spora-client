# C-07: ограниченный anti-DPI helper

Владелец NET-01. Helper использует проверенный внешний движок/профили; не является частью пользовательской криптографии. Опыт Flowseal — диагностика и смена стратегий; текущий upstream-кандидат — zapret2. [Flowseal](https://github.com/flowseal/zapret-discord-youtube), [zapret2](https://github.com/bol-van/zapret2).

## Локальная граница

L0: Unix domain socket, доступ только сервисному UID через filesystem permissions и проверку peer credentials. Не открывать HTTP на внешнем интерфейсе. Права packet interception получает только helper; Client Core и его секреты остаются в другом процессе. Windows-реализация позже должна сохранить аналогичный контроль локального principal.

Фрейм локального RPC: uint32 big-endian длина JSON + UTF-8 JSON, максимум 8192 bytes. Один request_id и один ответ; команды сериализованы. JSON duplicate keys/unknown fields запрещены. Request envelope: `request_id:Id`, `method`, `params`. Response: `request_id`, `ok:boolean` и ровно одно из `result`/`error`.

| method | params | result |
|---|---|---|
| `list_profiles` | пустой объект | `profiles:[{profile_id, version, manifest_sha256, supported_os}]` |
| `activate` | `profile_id`, `endpoint_set_id:Id`, `lease_ms:integer(1000..3600000)` | `activation_id:Id`, `state=applied`, `expires_at_ms` |
| `status` | `activation_id` | `state:applied|rolled_back|expired|failed`, `profile_id`, `expires_at_ms` |
| `rollback` | `activation_id` | `state=rolled_back`; повтор идемпотентен |

Profile ID — `[a-z0-9][a-z0-9._-]{0,63}`, не путь к файлу и не командная строка. Endpoint set заранее создан оператором и ограничен адресами/портами выбранных Spora-сервисов. Клиент не передаёт shell, Lua, arbitrary argv или произвольный путь. Неизвестный method/field отклоняется.

`activate` с тем же request_id и параметрами возвращает ту же activation и не продлевает lease. Иные параметры с тем же ID — конфликт. Один endpoint set имеет одну activation; новая с другим request_id даёт BUSY до rollback/expiry, а не незаметно заменяет профиль. Dedup хранится до expiry+24h.

Ошибки: INVALID_ARGUMENT, FORBIDDEN, NOT_FOUND, IDEMPOTENCY_CONFLICT, BUSY, APPLY_FAILED, UNSUPPORTED_PLATFORM. Ошибка применения вызывает откат только собственных изменений. В ответах нет secrets, packet dumps и пользовательского содержимого.

## Работа с сетью

Helper регистрирует собственные правила и сохраняет handles для отката. Не выполнять глобальный reset firewall, DNS, proxy, hosts или сетевого стека. При аварии процесса supervisor/startup reconciliation удаляет принадлежащие ему просроченные правила; существующая связь вне endpoint set не изменяется.

`applied` означает установку правил, не успешный обход. Delivery Policy проверяет доступность отдельно: адрес → транспорт → TLS identity → сервисный API. Неверный сертификат — ошибка безопасности, не повод перейти на insecure TLS. Нет гарантии, что таймаут вызван DPI.

Бюджет проб: максимум 3 проверенных профиля на endpoint set за 5 минут, после неуспеха cooldown 5 минут. Это настройки стенда; любое изменение фиксируется в отчёте. Широкие сторонние site probes без согласованного endpoint set не выполняются. Gateway с радио не ждёт бесконечного перебора профилей до использования разрешённого резервного пути.

Профили и manifest поставляются как проверяемая версия; удалённый каталог не может прислать произвольную привилегированную программу. Не загружать .bat/Lua из пользовательского сообщения. Flowseal host lists не переносятся автоматически на Spora. Offline import возможен, обязательного центрального update endpoint нет.

Если пользователь разрешил только Tor, helper не включает прямой IP. Он устанавливается в точке, где реально влияет на фильтруемый трафик; наличие helper только на удалённом релейном сервере не доказывает доступность исходящего пути клиента. Mobile переносимость не считается выполненной Windows/OpenWrt демонстрацией.

Готовность: [AC-16](../../team/acceptance.md). Результат — работающий локальный adapter выбранного движка и отчёт rollback/probe; изменение системных настроек пользователя не относится к текущей документационной работе.
