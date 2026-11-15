# C-04 / C-05: Transport Gateway

Владельцы: GATEWAY-01, RADIO-01, DELIVERY-01. Gateway принимает закрытые route envelopes. Он не читает text, не изменяет E2EE и не обладает queue read/admin capability получателя.

## Route table

В L0 маршруты подготавливаются через локальный операторский интерфейс до outage. Каждый случайный `route_handle` неизменно связан с:

- ingress principal и его namespace/квотами;
- ролью ingress `client` или `peer`;
- типом цели `relay` или `peer_gateway`;
- для relay: URL, service trust anchor, queue_id, generation, write token и режим IP direct/Tor;
- для peer: TLS endpoint и trust, peer token, удалённый route_handle, radio link IDs и обратный путь;
- неизменной политикой полного пути, включая финальный IP-выход, и допустимыми priority classes.

Секреты лежат вне публичной конфигурации. Route handles непубличны, контактны/направлены; это не глобальный каталог. При смене назначения создаётся новый handle. Старый обслуживает принятые обязательства до expiry; не переназначать его другой очереди.

Принципал client может обращаться к разрешённому relay или peer. Принципал peer в L0 может только к конечному relay, включая colocated relay; повторная отправка к следующему peer запрещена. Это ограничивает C-05 одним межшлюзовым переходом и исключает произвольные циклы.

## HTTP операции

| Операция | Назначение | Ответ |
|---|---|---|
| PUT `/v1/transfers/{transfer_id}` | Принять TransferPut | 201 после первого commit / 200 повтор; TransferStatus |
| GET `/v1/transfers/{transfer_id}` | Получить состояние | 200 TransferStatus либо 404 |
| POST `/v1/transfers/{transfer_id}/cancel` | Прекратить дальнейшую отправку | 200 TransferStatus; не удаляет уже переданное |

Все требуют Gateway bearer. Токен определяет namespace; GET/cancel недоступны другому principal. Для IP между gateway используется тот же API с principal=peer, собственным токеном и удалённым route_handle. Это не передача исходного клиентского bearer соседу.

TransferPut: `route_handle`, `delivery_id`, `envelope_b64url`, `envelope_sha256`, `expires_at_ms`, `allowed_paths:[ip|meshcore]`, `priority:interactive|control`. Допустимые значения priority ограничены ingress capability. Поля immutable; transfer_id и payload сохраняются перед первым вызовом.

`allowed_paths` выбирает разрешённые способы межшлюзового перехода внутри заранее согласованного полного маршрута. IP mode direct/Tor уже закреплён route table; `ip` не разрешает произвольный direct fallback. Client Policy проверяет весь маршрут, а не только первый hop. При principal=peer цель конечная и не выбирает новый межшлюзовой путь. Радиопакет не несёт произвольный URL или новые полномочия.

## Принятие и ограничения

Gateway проверяет auth, route scope, digest, expiry и доступную квоту. Если разрешён только meshcore и bundle больше 4096, ответ TOO_LARGE до принятия. При разрешённом IP тот же объект может быть принят как IP-only eligible; отсутствие радиопригодности видно в `radio_eligible=false`. Нельзя спустя час обнаружить, что обещанный radio-only объект принципиально не передаваем.

После принятия Gateway хранит объект до исходного expiry даже при успешной передаче Relay/peer или отмене автоматических повторов. L0 не имеет раннего GC по custody ACK. Это намеренно простой контракт: освобождение последней копии не зависит от чужого неподтверждённого заявления.

TransferStatus содержит: gateway_id, transfer_id, route_handle, delivery_id, envelope_sha256, accepted_at_ms, expires_at_ms, custody_state, forward_state, radio_eligible, optional last_error/next_attempt_at_ms.

`custody_state`: stored → expired. `forward_state`: pending → peer_stored или relay_stored; pending → blocked/cancelled/expired. Из blocked можно вернуться в pending после устранения временной причины. Cancelled/expired прекращают новые попытки, но факты уже выполненной передачи не отменяются; поздние ответы пишутся как диагностические факты, не дают UI ложное E2EE delivered. Для сохранения фактов реализации хранит историю попыток отдельно от этого краткого состояния.

После `peer_stored` отправитель прекращает активные radio data retries и сохраняет резервную копию до срока. `relay_stored` — факт непосредственного вызова Relay этим Gateway. Для исходного клиента оба состояния являются отчётом Gateway. Копия relay receipt, пересказанная gateway, не является независимой цифровой подписью Relay.

## Маршрут по радио

Gateway A строит RadioBundle из удалённого route_handle B, того же delivery_id, expiry и envelope. Затем RADIO-01 передаёт его в C-05. Gateway B проверяет link peer → разрешённый route_handle, expiry и capacity, атомарно сохраняет spool и выдаёт STORED. Только после commit вызывает C-03 конечного Relay. Если relay недоступен, B хранит и повторяет до срока.

Если одновременно пришли IP и radio копии, они сопоставляются в одном namespace peer по transfer_id. Нормализованное сравнение использует route_handle, delivery_id, expiry и envelope bytes. IP-поля allowed_paths/priority для peer не меняют полномочия конечного маршрута и нормализуются к его фиксированной политике; клиентские запросы сравнивают все исходные поля. Разные данные с тем же transfer_id — конфликт и отсутствие второго эффекта.

Обратный E2EE receipt — отдельный зашифрованный объект с новым transfer_id/delivery_id и настроенным обратным маршрутом. Наличие радио в одном направлении не доказывает наличие обратного. Отсутствие обратного ACK не считается доставкой, даже если пользователь мог увидеть текст.

## Retry и восстановление

Forwarding job создаётся в той же транзакции, что и spool. После crash восстанавливаются accepted time, expiry, маршрут и исходные байты. Crash после успешного PUT в Relay, но до записи результата, приводит к повтору того же delivery_id, не новой записи.

Смена IP ↔ radio использует тот же transfer_id для одного peer и тот же delivery_id для одного relay destination. Radio frames получают новые транспортные counters; E2EE ciphertext не пересоздаётся. После появления IP нужна успешная проверка сервиса и 30 секунд устойчивого состояния перед возвратом bulk-повторов; один успешный socket connect не достаточен. При любой гонке конечное сообщение применяется один раз.

Нет открытого HTTP CONNECT, DNS proxy, произвольного SSRF или автоматического импорта чужих route advertisements. Discovery и динамическая выдача маршрутов — следующий отдельный контракт.

Готовность: [AC-09–AC-15](../../team/acceptance.md), включая полную потерю ответа после commit, заполнение spool и параллельный приём по двум средам.
