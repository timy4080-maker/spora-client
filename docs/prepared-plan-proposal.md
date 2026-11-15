# Предложение порта SEC-01 / PreparedPlan

Статус: проект решения для выбора реального provider; F6/A1 не закрыт. Публичный `CryptoProvider` этого коммита остаётся session-only и test-only. Нельзя объявлять поддержку stateful wrap, handshake или PQ-update на основании существования этой записки.

Предлагаемый результат каждого prepare/wrap/unwrap собирается Core в следующий Rust-подобный контракт:

```rust,ignore
struct StateRef { kind: StateKind, scope: Scope, id: Id }
enum ExpectedRevision { Absent, At(u64) }
struct ReadVersion { state: StateRef, expected: ExpectedRevision }
enum StateMutation { Create(Vec<u8>), Replace(Vec<u8>), Delete }
struct StateChange { read: ReadVersion, mutation: StateMutation }
enum Readiness { Ready, Pending { intent: Vec<u8> } }
enum Predicate { DurableCommit, ProviderEvidence { kind: EvidenceKind, id: Id } }
struct Dependency { dependent: PlanItemId, prerequisite: ControlId,
                    predicate: Predicate, allowed_paths: TransportConstraints }
struct PreparedPlan {
    operation: Option<Operation>, readiness: Readiness,
    read_set: Vec<ReadVersion>, state_changes: Vec<StateChange>,
    device_plans: Vec<DevicePlan>, route_plans: Vec<RoutePlan>,
    control_operations: Vec<ControlOperation>, dependencies: Vec<Dependency>,
}
```

`StateKind` включает Session, SkippedKeys, Prekey, IdentityTrust и RouteState. Scope включает profile/provider и session либо route+generation. RoutePlan хранит binding к устройству, неизменный route snapshot/version, envelope, delivery_id, digest, expiry и ссылки на dependencies; route delta является StateChange, а не отдельным побочным эффектом. DevicePlan хранит свой ciphertext, session/generation и ссылки на соответствующий write set. Describe перечисляет поддержанные state/control/evidence kinds и overhead bounds. Неизвестный predicate запрещает dispatch.

Core передаёт всем шагам общий изолированный staged snapshot. Encrypt → wrap нескольких маршрутов и unwrap → decrypt → receipt encrypt последовательно видят подготовленные изменения. Общая запись имеет одну исходную expected revision и одну итоговую мутацию; несогласованные изменения одной revision отклоняются. Read set включает записи, которые не менялись, и ожидания отсутствия.

Один BEGIN IMMEDIATE проверяет read set, sender stream и recipient/route snapshots и сохраняет полный план, новые состояния, controls, граф, budgets и журнал. Любой конфликт откатывает всё. Pending intent не выдаётся за queued. Worker проверяет durable evidence и transport constraints перед claim; наличие Relay ACK само по себе не доказывает готовность криптографического обмена. Срок истёкшей зависимости останавливает зависимые jobs, не продлевая text TTL. Граф ограничен по вершинам/рёбрам/байтам и проверяется на циклы до commit.

Успешный control-only decrypt фиксирует план без ApplicationOperation и без receipt. Для ошибки аутентификации внутренняя session mutation не допускается; точные допустимые route/provider mutations для каждого отказа задаёт адаптер выбранной библиотеки. Нельзя придумывать эти правила до SEC-01 spike.

До замены runtime нужны: таблицы read/write sets, controls/intents/dependencies/evidence; schema version и миграция; adapter библиотеки; тесты конфликта общей записи, rollback route mutation, control-only decrypt, pending intent после restart, reorder/loss, expiry зависимостей и границ графа. Отдельная БД upstream без общей транзакции неприемлема.
