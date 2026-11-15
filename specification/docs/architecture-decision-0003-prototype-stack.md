# ADR-0003: стек первого прототипа и границы криптографической интеграции

Дата: 14 ноября 2026 года. Статус: принят для разработки синтетического L0. Владельцы: ARCH-01, CLIENT-01, SEC-01, DELIVERY-01, OPS-01. Выбор рабочего E2EE provider и закрытие G-CRYPTO остаются результатом SEC-01.

## Решение

| Часть | Базовый выбор |
|---|---|
| Client Core, Delivery, Relay и Gateway | Rust, Cargo workspace; Core/Provider/Delivery — модули одного клиентского процесса; Relay/Gateway отдельны от клиентских секретов |
| Асинхронный ввод/вывод | Tokio; blocking storage/crypto выполняются вне executor threads |
| Локальное хранение | SQLite через rusqlite, одна БД на Client profile; отдельная БД каждого Relay/Gateway; явные SQL-транзакции и миграции |
| HTTP | Axum для сервисов, reqwest + rustls для клиента; TLS 1.3 и проверки trust anchor по C-03/C-08; redirects с credentials запрещены |
| Первый интерфейс | Минимальный CLI; мобильный/desktop GUI не входит в первый runnable Core |
| Проверки | Rust unit/integration tests, deterministic clock/transport и crash harness; существующий Python validator остаётся инструментом документации |
| E2EE | Изолированный provider adapter; libsignal — первый кандидат SEC-01, synthetic provider — отдельный test-only пакет |
| Первый воспроизводимый стенд | Linux x86_64 в CI/контейнерах; на Windows допустим WSL2. Нативная поддержка ОС и защищённый keystore требуют отдельных проверок |

Это выбор компонентов, не результат их сборки в Spora. Первый коммит реализации фиксирует Rust toolchain, Cargo.lock, версии SQLite/features и образ стенда; SEC-01 фиксирует полный upstream commit/tag, toolchain и лицензионные сведения кандидата. Плавающие main/latest в воспроизводимой сборке запрещены. Номер версии без проверки совместной сборки здесь не выдаётся за проверенную конфигурацию.

## Почему этот стек

Rust соответствует ранее выбранному модульному core и позволяет исследовать интеграцию с Rust-реализацией libsignal без обязательного межпроцессного хранения crypto state. Upstream предоставляет Java/Swift/TypeScript bindings, предупреждает, что использование вне Signal не поддерживается и API может меняться, и публикует AGPL-3.0. Поэтому прямой Rust adapter — наша инженерная ставка для spike, а не обещание стабильного SDK. Pinning, обновления и совместимость лицензии с моделью распространения Spora проверяются в SEC-01; лицензия самого Spora этим ADR не назначается. [Официальный репозиторий libsignal](https://github.com/signalapp/libsignal).

Tokio, Axum и reqwest дают совместимую основу асинхронного HTTP; rusqlite оставляет явную границу SQLite transaction, необходимую для session delta + outbox. Наличие этих библиотек само по себе не реализует TLS policy, долговечность или C-02. [Tokio](https://docs.rs/tokio/latest/tokio/), [Axum](https://docs.rs/axum/latest/axum/), [reqwest](https://docs.rs/reqwest/latest/reqwest/), [rusqlite](https://docs.rs/rusqlite/latest/rusqlite/).

Этот ADR уточняет §12 ADR-0001: для текущих C-01–C-05 первым исследуется libsignal, а SimpleX/SimpleXMQ остаётся альтернативой готового стека. SimpleX предлагает собственную chat library и протоколы; применимость его storage/transport границ к Spora требует отдельного spike. Мы не утверждаем, что SimpleX не подходит. Если libsignal не удовлетворяет атомарности, лицензии, поддержке или radio dependencies, SEC-01 предъявляет blocker и пересмотр ADR; библиотеку не переписывают ради Rust, E2EE не ослабляют. [Официальный SimpleX Chat](https://github.com/simplex-chat/simplex-chat).

Python остаётся средством валидации и экспериментов. Предложенные в ответе на ревью имена `core/*.py` описывают модули, но не фиксируют язык продукта. TypeScript UI, мобильные оболочки и иная серверная БД могут появиться по отдельной потребности; сейчас они не нужны для проверки транзакционных границ.

## Хранилище и модель отказов

Все пишущие соединения явно устанавливают и проверяют `journal_mode=WAL`, `synchronous=FULL`, `foreign_keys=ON`, `busy_timeout=5000` и `wal_autocheckpoint=1000`. Значения timeout/checkpoint — начальные параметры L0, не гарантия производительности. Запись сериализуется store worker; `BEGIN IMMEDIATE` и CAS защищают commit, но не заменяют проверки уникальности и бюджетов внутри транзакции. Network await внутри транзакции запрещён. Prepared crypto callbacks работают на staged store; блокирующие обращения не занимают Tokio executor.

В WAL режиме FULL синхронизирует WAL при commit; NORMAL не даёт той же долговечности при потере питания. Это предполагает корректные sync/barrier файловой системы и накопителя. Для нового store нужны корректное создание файлов и синхронизация каталога средствами ОС; точные VFS/ФС/носитель записываются в отчёт. Сетевой диск и синхронизация каталога профиля облачным клиентом не входят в baseline. Process kill, потеря питания и restore старого snapshot — три разные проверки; первые две не доказывают третью. [SQLite: synchronous](https://www.sqlite.org/pragma.html#pragma_synchronous).

Выбираем версионированные миграции с первого schema.sql: `PRAGMA user_version`, согласованный schema_version в meta, последовательные SQL migrations, каждый шаг и повышение версии в одной транзакции. Незнакомая более новая версия даёт явный отказ. Изменение формата secret blobs требует отдельной миграции и проверки kek_id, а не одного `CREATE TABLE IF NOT EXISTS`. Проверка прерывания upgrade обязательна до заявления совместимости. Откат бинарника не должен автоматически откатывать активную crypto DB из backup.

В L0 нет обещания шифрования всей БД. Synthetic store содержит только искусственные данные. До реального provider SEC-01 выбирает платформенный keystore и at-rest scope, реализует раздельные create/open и восстановление незавершённой инициализации. Наличие ОС keystore само по себе не означает монотонного счётчика или anti-rollback защиты. Старый active ratchet не импортируется; полное восстановление — SEC-02.

## Проверяемый переход к реальному provider

SEC-01 обязан предъявить pinned build и результаты: асинхронный handshake/prekeys; независимые device sessions; transactional callback adapter с полным write set; concurrent CAS/crash; reorder/skipped keys; crypto-valid/app-invalid; control-only receive; stateful wrapping; персистентные dependencies; байты handshake/normal/PQ update/нового устройства и пригодность радио. Route wrapping и авторизация устройств не считаются автоматически предоставленными libsignal.

Если native API кандидата не умеет staged prepare, adapter должен доказать эквивалентность изолированного write set и атомарного commit Core. Раздельная БД provider с best-effort синхронизацией неприемлема. M1 допускает synthetic provider с независимыми тестовыми ключами устройств; M2 требует реальный provider и G-CRYPTO. Смена synthetic на real не происходит in-place в старом тестовом профиле.

Решения по пяти пунктам подготовки и разбор ответа на ревью: [итог первого этапа](team/preparation-complete.md). Нормативная форма плана: [C-02](contracts/v0.1/client-core.md); проверки: [AC-05/07/08/17](team/acceptance.md).
