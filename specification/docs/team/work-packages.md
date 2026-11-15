# Задания команде: прототип Spora L0

Карточки можно переносить в issue tracker без изменения технического содержания. Имена исполнителей назначает руководитель команды; здесь указаны роли владельцев. Одна роль может принадлежать тому же человеку, что и другая. Ни одна карточка не считается выполненной наличием одного README или успешным happy path.

Обязательное чтение: [контракты](../contracts/v0.1/README.md), [инварианты](../contracts/v0.1/invariants.md), [приёмка](acceptance.md), [итог подготовки](preparation-complete.md). Контракты v0.1.1 — общая входная зависимость всех задач. Базовый стек L0 принят в [ADR-0003](../architecture-decision-0003-prototype-stack.md): Rust, Tokio, SQLite/rusqlite, Axum/reqwest и CLI. SEC-01 проверяет libsignal первым кандидатом и при blocker инициирует пересмотр решения; библиотеку не переписывают ради единого языка.

## Владение и последовательность

| ID | Accountable owner | Можно начать | Зависимость для интеграции | Результат |
|---|---|---|---|---|
| ARCH-01 | Архитектор/техлид | Сейчас | — | Версия контрактов, рассмотрение изменений, журнал решений |
| SEC-01 | Разработчик криптографической интеграции + security reviewer | Сейчас | Контракты C-02, измерения RADIO-01 | Выбранный provider и реальный защищённый обмен |
| RELAY-01 | Backend/storage | Сейчас | OpenAPI | Транзакционный Relay C-03 |
| GATEWAY-01 | Backend/delivery | Сейчас с Relay mock | RELAY-01, RADIO-01 | Spool и маршруты C-04/C-05 |
| RADIO-01 | Embedded/network | Сейчас с synthetic payload | GATEWAY-01, реальное оборудование | Adapter C-05/C-06 и отчёт измерений |
| CLIENT-01 | Client/core | Сейчас с test provider | SEC-01 | Core, локальная БД и минимальный CLI |
| DELIVERY-01 | Client/network | Сейчас с Core/Relay mocks | CLIENT-01, RELAY-01, GATEWAY-01 | Outbox workers, статусы, failover |
| NET-01 | Networking/platform | Сейчас на отдельном стенде | OPS-01, DELIVERY-01 | Ограниченный anti-DPI helper C-07 |
| OPS-01 | Platform/SRE | Сейчас | Готовые интерфейсы сервисов | Воспроизводимый стенд и runbooks |
| QA-01 | QA/distributed systems | Сейчас | Все компоненты по мере готовности | Детерминированный fault harness и отчёт AC |
| SEC-02 | Client security | После SEC-01 | Новый ADR восстановления | Потеря/замена устройства перед внешним пилотом |

Первые независимые работы: SEC-01, RELAY-01, RADIO-01, OPS-01, QA-01; CLIENT/GATEWAY/DELIVERY могут начать с mocks по контрактам. Подмена mock на реальную зависимость — отдельный проверяемый переход. Дедлайн коммерческого запуска не выводится из этой таблицы.

Взаимные ссылки GATEWAY-01/RADIO-01 обозначают общую интеграционную приёмку, а не требование ждать завершения соседней команды. Сначала Gateway реализует локальный port из C-05 с fake-radio, а RADIO реализует тот же port и codec с fake-gateway; затем они подключаются к общему transactional store. SEC-01 получает ранние измерения RADIO-01 до завершения полного стенда.

## Порядок интеграции

| Этап | Собираемый результат | Условие перехода |
|---|---|---|
| M0 — спецификация | Общие типы, wire vectors, закреплённые владельцы интерфейсов | Валидатор пакета проходит; реальные исполнители назначены |
| M1 — синтетический IP | Два клиента, два Relay, Gateway с fake-radio, crash harness | AC для хранения, retries и cursor проходят; данные только синтетические |
| M2 — защищённый IP | Реальный SEC-01 provider вместо mock; приватные приглашения | G-CRYPTO, AC-07/17 и review интеграции; E2EE receipts подтверждаются |
| M3 — радиорезерв | Два Gateway с Companion, затем Repeater; WAN outages | AC-09–AC-15, G-RADIO; известны реальные задержки и пределы |
| M4 — ограниченный внешний пилот | Эксплуатируемый стенд с восстановлением устройств | Все gates C-08; ограничения опубликованы; незакрытые gates не считаются пройденными |

Работы NET-01 идут параллельно; результаты проверяются на M2/M3. Отсутствие подтверждённого anti-DPI профиля не блокирует корректную IP-доставку в доступной сети, но не позволяет заявлять испытанный обход блокировок.

```mermaid
flowchart LR
    SPEC["Контракты v0.1"] --> RELAY["RELAY-01"]
    SPEC --> SEC["SEC-01"]
    SPEC --> RADIO["RADIO-01"]
    SPEC --> CLIENT["CLIENT-01"]
    RELAY --> GW["GATEWAY-01"]
    RADIO --> GW
    SEC --> INTEG["Защищённая интеграция"]
    CLIENT --> DELIVERY["DELIVERY-01"]
    GW --> DELIVERY
    RELAY --> DELIVERY
    DELIVERY --> INTEG
    INTEG --> QA["QA-01: AC и ограничения"]
```

## ARCH-01 — владение контрактами

Вход: ADR-0001/0002 и текущий пакет. Выход: утверждённые для прототипа версия, owner каждого C-ID, список изменений и миграций. Обязанность: рассматривать несовпадения схем/семантики до merge зависимых реализаций. При изменении ABI/API обновить examples и отрицательные проверки. Нельзя закрыть криптографический blocker переименованием test provider в production.

Готовность: все интерфейсные изменения имеют объяснение, владельцев обеих сторон и conformance fixture; нет двух актуальных несовместимых определений поля.

## SEC-01 — выбор и интеграция E2EE

Вход: [C-02](../contracts/v0.1/client-core.md), ограничения радио, [ADR-0003](../architecture-decision-0003-prototype-stack.md). Сделать ограниченный spike libsignal; SimpleX/SimpleXMQ остаётся альтернативой с отдельной проверкой границ интеграции. Сравнивать конкретные pinned versions, а не названия проектов. Зафиксировать upstream commit, toolchain, лицензию и план обновлений; выбор кандидата не закрывает G-CRYPTO.

Результаты: ADR выбора библиотеки и suite; лицензия/план обновлений; формат и проверка приглашения; создание асинхронной сессии; prekey ownership без двойной выдачи; device/session binding; route wrapping без общего внешнего ID; атомарное сохранение state; запрет downgrade. Измерить байты и dependencies для первого сообщения, обычного сообщения, PQ update, смены устройства и повторного установления сессии.

Обязателен полный PreparedPlan: callbacks/write set session/prekey/identity/route state, control operations, dependency predicates/readiness и измеренный overhead. Доказать atomic commit всех затронутых устройств, reorder/skipped keys, crypto-valid/app-invalid и control-only receive; dependency больше radio budget должна ждать допустимого пути после restart. Совместно с CLIENT-01 поставить положительные/отрицательные CBOR ApplicationOperation vectors. Наличие keystore не объявлять anti-rollback защитой; границу нового профиля и restore согласовать с SEC-02.

Не входит: разработка собственных криптографических примитивов, общественный identity registry, социальное восстановление. Если кандидат не удовлетворяет C-02, оформить конкретный blocker, предложить минимальный adapter/изменение контракта; не выдавать plaintext или неподдерживаемый bypass как успех.

Приёмка: AC-07, AC-17; независимый review интеграции; внешний интерфейс provider работает с транзакционным store. Передача реальных пользовательских сообщений заблокирована до этого результата, но server/transport задачи могут продолжаться с синтетическими bytes.

## RELAY-01 — очереди доставки

Вход: [C-03](../contracts/v0.1/relay.md), OpenAPI, fixtures. Реализовать capability scopes, provisioning, PUT, snapshot paging, consume, suspend, receipts, dedup/tombstone, квоты и expiry.

Выход: runnable service, миграции хранения, contract tests, минимальная операторская инструкция, отчёт crash points. Доказать atomic sequence/quota/record и отсутствие ACK до durability. Совместимость проверять клиентом другой команды, не только тестами своего SDK.

Не входит: E2EE, federation, full history, push, dashboard. Готовность: AC-01–AC-06, AC-19; повреждение диска не скрывается за новым пустым журналом со старой generation.

## GATEWAY-01 — spool и маршруты

Вход: [C-04/C-05](../contracts/v0.1/gateway.md), Relay stub, radio adapter interface. Реализовать immutable route handles, namespace ingress, stable transfer IDs, нормализацию peer request между IP и радио, disk quotas, forward jobs и ограниченный terminal peer→relay путь.

Выход: gateway service/module, конфиг без встроенных секретов, интеграция с C-03, fake-radio adapter для fault harness. Для реального радио подключить RADIO-01 без изменения смысла ACK.

Не входит: open proxy, глобальный роутинг, client decrypt, динамический gateway discovery. Готовность: AC-09, AC-11, AC-13, AC-14, AC-19. Сохранение custody и forwarding state после crash проверяется отдельно.

## RADIO-01 — MeshCore и бюджет эфира

Вход: [radio wire и C-06](../contracts/v0.1/meshcore.md), golden vectors. Сначала реализовать codec/reassembly с искусственным каналом; затем USB Companion, реальные tx/rx и обратный путь. Использовать готовую AEAD-библиотеку.

Выход: adapter, scheduler, persistent counter reservations и replay windows, commissioning procedure, tests на лимиты/несовместимые firmware, измерения full envelope/airtime. В отчёте обязательны модели плат, версии firmware и настройки RF. Точные частоты/мощности определяются для места испытаний.

Не входит: fork MeshCore без доказанного blocker, новый MAC/шифр, публичная рассылка всех сообщений, гарантии дальности по рекламе устройств. Готовность: AC-10–AC-15, участие в AC-17. Без железа можно завершить codec subtask, но нельзя закрыть аппаратную приёмку RADIO-01.

## CLIENT-01 — история и транзакционный core

Вход: [C-01/C-02](../contracts/v0.1/client-core.md). Реализовать local store, staged crypto adapter, message/request IDs, inbox/apply/receipt outbox, журнал UI-событий, policy settings и минимальный CLI для стенда.

Выход: runnable client с возможностью заменить test provider на SEC-01 без изменения HTTP peers; tests transaction/CAS/crash. Данные test provider маркируются и не смешиваются с настоящими профилями.

Первый коммит реализации: store/schema и версионированные migrations, create/open с проверкой kek_id, typed errors, независимые inbox/apply/consume workers, per-device PreparedPlan и synthetic provider с независимыми ключами устройств. Применять настройки SQLite из ADR-0003. Отчёт AC-05 содержит два самостоятельных прогона: restart и apply после подтверждённого удаления payload на Relay без refetch. Добавить concurrency/quota/receipt replay tests, read/security/journal resync и ApplicationOperation codec vectors; «21/21 из чата» свидетельством не является.

Не входит: полноценный мобильный UI, backup recovery, группы, перенос plaintext через gateway. Готовность: AC-01, AC-05, AC-07, AC-08; клиент не показывает delivered по gateway/relay ACK.

## DELIVERY-01 — доставка, повторы и статусы

Вход: Core jobs, C-03/C-04, helper C-07, политика маршрутов. Реализовать retries с тем же ID, per-source cursors, per-device recipient snapshot, независимые path facts, expiry/cancel, выбор IP/Tor/radio без ослабления политики, переключение после восстановления IP.

Выход: worker с fake clock и отключаемыми adapters; пользовательские состояния с точными пояснениями; инъекция ошибок сети. Не входит: решение о криптографии, обход quorum restrictions, отправка новым устройствам старых сообщений без history-transfer.

Jobs хранят immutable route/destination snapshots, lease/worker_id, исходные bytes/ID/expiry и durable dependencies. Проверять policy перед dispatch, ACK по сохранённому binding, cancel в транзакции. Consume jobs создаются вместе с inbox/cursor в TX1; их восстановление не зависит от fetch или успешного apply. Не принимать relay ACK за выполненный crypto prerequisite без правила SEC-01.

Готовность: AC-04, AC-05, AC-08, AC-14, AC-18. Радиопригодность определяется реальным размером конверта и dependencies provider. Возврат на IP не перешифровывает то же событие без транзакционного основания.

## NET-01 — anti-DPI adapter

Вход: [C-07](../contracts/v0.1/anti-dpi.md), разрешённый тестовый endpoint set. Выбрать pinned upstream/version, подготовить ограниченный set профилей, process separation, lease/rollback, диагностику стадии отказа и safe update manifest.

Выход: helper на одной согласованной платформе, тесты запрета arbitrary argv/Lua/путей, изоляции трафика и аварийного отката; отчёт успешных и неуспешных сетевых условий. Отсутствие реального DPI стенда отмечается, не заменяется фразой «обход работает».

Не входит: системный reset firewall/DNS, отключение TLS/антивируса, обещание поддержки всех ОС. Готовность: AC-16 и доставка сохраняет остальные разрешённые пути при отказе helper.

## OPS-01 — воспроизводимый стенд

Вход: [C-08](../contracts/v0.1/ops-and-security.md). Подготовить локальные конфиги двух независимых Relay, двух Gateway и двух Client; управление test TLS identities, capability files, migrations, storage limits, health и metrics. Секреты генерируются при запуске, не в образах.

Выход: одна документированная процедура поднятия/остановки синтетического стенда, инструкция MeshCore commissioning, backup restrictions, rollback обновления и сценарий переноса релея. Отдельный профиль запрещает RF до конфигурации оператором.

Готовность: другой участник воспроизводит IP-стенд по инструкции; нет секретов в Git/logs; проверены disk full, restart и broken restore. Hardware стенд требует участия RADIO-01.

## QA-01 — модель отказов и приёмка

Вход: [acceptance.md](acceptance.md), invariants и fixtures. Подготовить детерминированный transport shim: delay/drop/duplicate/reorder, controllable clock, crash hooks before/after commit и ACK; seed записывается.

Выход: отчёт по каждому AC со ссылкой на revision, конфигурацию, seed/trace и результат; counterexamples для outbox/cursor/custody. Небольшая TLA+/PlusCal модель полезна для I-02/I-03/I-07/I-08, но не подменяет executable crash tests. Нельзя закрыть задачу на happy path или только на unit tests.

Готовность: весь L0 acceptance matrix пройден либо конкретно помечен blocked аппаратурой/SEC-01; blocked означает незавершённый gate, не успешную приёмку.

## SEC-02 — восстановление и второе устройство

Следующий пакет после SEC-01; в текущую реализацию L0 не включён. Результат: ADR и контракт device authorization/revocation, secure history transfer, восстановление идентичности отдельно от истории и создание новых сессий/поколения вместо запуска старого ratchet. Проверить DB-only restore, rollback при сохранённом marker и параллельный полный клон. Указать доверенную опору вне snapshot либо процедуру, исключающую продолжение старого состояния; не предполагать, что любой TPM/Keychain/keystore предоставляет нужный монотонный механизм. L0 допускает restart актуального store, но запрещает импорт старого backup как live profile. G-RECOVERY остаётся незакрытым, внешний пилот до SEC-02 не разрешён.

## Общая форма сдачи задания

PR содержит: проблему и поведение, затронутые C/I/AC IDs, инструкцию запуска, фактические результаты проверок, миграции/откат, известные ограничения. Secrets и packet captures с пользовательскими данными не прикладываются. Review выполняют владелец компонента и потребитель интерфейса; security-sensitive изменения дополнительно SEC-01. Публичный API без обновлённой спецификации не принимается.
