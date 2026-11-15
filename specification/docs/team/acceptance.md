# Приёмка Spora L0

Все проверки ниже — требования к будущей реализации. В момент подготовки документации проверены только структуры контрактов, ссылки и golden vectors; сервисы, реальное радио и DPI не тестировались.

## Стенд и отчёт

Логические участники: Client A, Client B, два Relay, Gateway A/B, два Companion и при multihop отдельный Repeater. Один операторский процесс с двумя портами не доказывает независимость инфраструктуры. Начальные маршруты и ключи выдаются до отключения IP; обратный маршрут обязателен.

Для каждого AC фиксировать component revision, contract version, config без secrets, seed, clock offsets, точку crash, наблюдаемые durable records, network trace без plaintext и итог. Состояние интерфейса само по себе не доказательство хранения. Для kill/process/power loss/disk destruction отдельно указать, что именно имитировалось.

## Матрица проверок

| ID | Действия и инъекция | Проверяемый результат | I / владельцы |
|---|---|---|---|
| AC-01 | Повторить send request и PUT 100 раз; затем тем же ID послать отличающиеся поля | Один logical message/seq/record; исходный accepted/expiry; отличия дают конфликт | I-03/04; CLIENT, RELAY |
| AC-02 | Убить Relay до commit, после commit до ACK и после ACK | До commit нет stored; после commit повтор находит ту же запись; ACKed запись восстанавливается в заявленной модели диска | I-02/06; RELAY, QA |
| AC-03 | Заполнить quota; приблизить expiry; повторить после expiry; откатить часы | Старые обязательства не вытеснены; новые явным отказом; повтор не продлевает срок; readiness останавливает опасный приём при clock rollback | I-07/11/12; RELAY, OPS |
| AC-04 | Создать seq 1..5, consume 2, expire 3; page limit=2, concurrent append 6 | Курсор проходит постоянные дырки, не пропускает live entries снимка; GET ничего не удаляет; после restart high watermark не уменьшился | I-08; RELAY, DELIVERY |
| AC-05 | Отдельные прогоны restart и утраты серверной копии после consume; crash вокруг TX1/TX2, ошибки и исчерпание места по оракулу ниже | Две независимые проверки сохранности; восстановление jobs и inbox без refetch; apply один раз; receipt из outbox | I-05/06/07/08/11; CLIENT, DELIVERY, SEC |
| AC-06 | Write token пробует read/consume/admin; Read пробует write; чужой provisioning principal пробует replay create | Запрет до раскрытия данных; другой device queue не затрагивается; tokens не попадают в errors/logs | I-09; RELAY, SEC |
| AC-07 | Concurrent multi-session CAS; stateful wrap/unwrap и prekey callbacks; crash до/после полного plan commit; control-only receive; crypto-valid/app-invalid; provider отсутствует | Все state changes/control objects/outbox атомарны; проигравший plan не выходит в сеть; нет nonce/state reuse при актуальном crash-recovery, plaintext fallback и ложного receipt | I-05/10/12; SEC, CLIENT |
| AC-08 | Два peer target devices с независимыми ключами и отдельный own-sync; чужой route binding; CAS conflict одной сессии; отказ одного адресата; receipts по оракулу ниже | Каждый device получает свой ciphertext и маршруты; нет частичного commit; чужая очередь не очищается; sync ACK не становится delivered собеседнику | I-01/05/09/14; CLIENT, DELIVERY |
| AC-09 | IP и radio одновременно приносят один peer transfer; crash Gateway до/после spool commit и Relay PUT | Один spool/forward effect; stable relay delivery_id; разные поля дают конфликт | I-02/03/04; GATEWAY |
| AC-10 | Отправить golden frames; изменить authenticated header/tag; valid-AEAD frame с неверными index/count/size | Межъязыковое совпадение байтов; malformed input не вызывает allocation storm, ложный прогресс или применение | I-10/13; RADIO, SEC |
| AC-11 | Radio local OK без peer; partial PROGRESS; затем STORED B без доступного Relay; потеря обратного client receipt | Уровни ACK различаются; A хранит копию; B повторяет forward; UI не выдаёт delivered до E2EE receipt | I-01/02/07; RADIO, GATEWAY, CLIENT |
| AC-12 | Потеря/перестановка frames; reboot после reservation counters; повтор counter; старый snapshot keys | Счётчики не повторяются; replay не применяется; восстановление требует нового commissioning; новые повторы имеют новые counters | I-12; RADIO, SEC |
| AC-13 | Более 4 partial transfers от peer; слишком большой bundle; fake route; попытка peer→peer; истощение airtime | Явный bounded reject/drop; память/диск ограничены; нет IP↔radio циклов и бесконечного ACK/retry | I-11/13; RADIO, GATEWAY |
| AC-14 | IP падает посреди send и возвращается посреди radio transfer; политика запрещает direct или RF | Один logical apply; retries прекращаются по уровню подтверждения; нет запрещённого пути и скрытого изменения криптографии | I-03/10; DELIVERY, GATEWAY |
| AC-15 | Реальные две платы; затем третий repeater; отключить WAN обоих или оставить WAN только у B; проверка обратной связи | E2EE text и receipt проходят разрешённый путь; измерены объём/airtime/задержки; несовместимая firmware явно диагностируется | I-01; RADIO, OPS |
| AC-16 | Helper apply/expiry/crash/rollback; неподходящий профиль; unknown endpoint; request с shell/Lua/path; TLS failure | Изменён только разрешённый трафик; нет произвольного исполнения/отключения TLS; откат воспроизводим; failures не объявлены успешным обходом | I-10/13; NET, OPS |
| AC-17 | Реальные handshake, normal send, PQ update, second-device setup; dependency больше radio budget; restart во время ожидания prerequisite | Измерены все bytes/dependencies; граф и readiness восстанавливаются; ждёт допустимый канал без downgrade/пропуска; expiry не продлевается | I-05/10/13; SEC, RADIO |
| AC-18 | Выключить сайт Spora, default directory, push и организации принадлежащие узлы; оставить выбранные независимые endpoints | Уже связанные foreground clients работают с заранее известными маршрутами; ручная конфигурация не требует центрального разрешения | I-10; DELIVERY, OPS |
| AC-19 | Восстановить Relay/Gateway из старого snapshot после ACK; сравнить с crash-recovery актуального журнала | Утрата ACKed данных обозначена broken, не скрыта новым пустым состоянием; старые ключи/курсор не клонируются | I-02/07/12; RELAY, GATEWAY, OPS |

## Точные частные оракулы

Для AC-04: если seq 1,4,5 live и снимок high=5, первая страница limit=2 возвращает 1,4, next_after=4, has_more=true. Вторая возвращает 5, next_after=5, has_more=false. Запись 6, добавленная после первого снимка, обязана появиться при последующем чтении. Истечение всех записей не сбрасывает high watermark в 0.

AC-05 сдаётся двумя отдельными результатами; один успешный прогон не заменяет другой. В основных сценариях fake clock оставляет text непросроченным до TX2; expiry проверяется отдельно:

| Прогон | Условия и инъекция | Обязательный оракул |
|---|---|---|
| Перезапуск | Несколько записей; до crash consume приостановлен и Relay сохраняет копии; crash до TX1, после TX1 до consume, до/после TX2 | До TX1 cursor прежний и consume отсутствует; после TX1 inbox/cursor/jobs восстанавливаются из БД. Заблокировать повторный GET: apply и consume восстанавливаются независимо, receipt только после TX2, проекция одна |
| Удаление серверной копии | После TX1 выполнить consume; проверить удаление payload и tombstone на Relay, затем запретить refetch/доступ к Relay; inject временную storage error до TX2, crash/restart и устранить ошибку | Локальный envelope сохраняется как единственная копия; он применяется один раз без загрузки с сервера. Receipt durable в outbox и отправляется после возврата доступного пути. Один 204 без проверки удаления payload недостаточен, поскольку consume неизвестного ID тоже даёт 204 |

Дополнительно потерять ответ успешного consume и отдельно получить 204 до crash: повтор исходного service/queue/generation/delivery_id идемпотентен. Для каждой точки проверить crash до/после TX2 и отсутствие повторного durable UI apply; повтор доставки journal event допускается с тем же seq.

В обоих прогонах внедрить CAS conflict, временную ошибку, unknown exception, NEED_KEY_MATERIAL и UNSUPPORTED_SUITE. CAS повторяется с новым snapshot; временная ошибка сохраняет вход; unknown остаётся в карантине; key/suite pending не удаляется и не выдаёт ложный receipt. Включить budgets live inbox/rejection/digest/outbox/индексов/резерва диска: TX1 целиком откатывается, cursor не продвигается, новые consume не создаются, прежние pending/карантин не вытесняются даже после expiry. Страница из 70 записей при вместимости 64 отклоняется целиком; затем limit=64 позволяет принять первые 64, остальные шесть остаются на Relay. Это не GC шести уже принятых записей.

Для AC-07 проверить полный write set: изменения двух device sessions и общей provider record, prekey deletion, route delta, обязательные control jobs и text outbox. CAS conflict любой записи или изменение read-only trust record из read set оставляет план незафиксированным и не даёт network send; crash после commit восстанавливает весь план. Повтор внутри одного маршрута сохраняет bytes/ID. Для crypto-valid/app-invalid фиксируются необходимые provider changes и rejection, но не logical message_id/receipt; при crypto failure session delta не фиксируется. Control-only receive не создаёт текст или delivery receipt. Повторные receipt jobs резервируются конкурентно в одной транзакции; restart, много cooldown и разные digest не обходят общие бюджеты, expired receipt не перевыпускается автоматически.

Для AC-08 использовать два peer devices B1/B2 и own-sync A2 с тремя независимыми наборами ключей/сессиями; в L0 они могут быть моделируемыми, один клиент на пользователя — реальным. Ciphertext B1 читается B1, но не B2/A2; каждый envelope направлен только в bound queue/generation адресата. Чужой route, смена device generation или route version до commit отвергает весь stale plan. CAS conflict B2 не фиксирует изменения B1/A2. После успешного commit недоступность B2 не мешает отправке B1, но не удаляет копию B2. Receipt A2 не даёт delivered контакту B; receipt B1 не даёт delivered B2. Проверить чужой контакт/разговор, совпадение message_id у разных контактов и late receipt после expiry/cancel без возобновления send.

Для AC-17 сохранять размеры каждого text/control envelope, зависимости и критерии readiness выбранной версии provider. Сценарий: text помещается в radio, обязательная dependency — нет; отключить IP, перезапустить Client. Text не отправляется в обход зависимости, plan остаётся pending; после возвращения разрешённого IP сначала выполняется необходимый обмен, затем разблокируется text. Relay ACK не подменяет provider verification. Проверить потерю/перестановку control messages, terminal failure и expiry dependency; сроки text не изменяются.

Отдельный набор SEC-02/G-RECOVERY: DB без marker, старая DB при сохранённом marker и параллельный полный клон профиля. Оракул — невозможность продолжить старую активную сессию через утверждённую процедуру/доверенную опору, а не совпадение файлов или случайная эпоха. До реализации SEC-02 это not-run/blocked gate, а не пройденная проверка L0. Обычный restart и защита от backup rollback в отчёте разделяются.

Для AC-11: TX command success не создаёт ни relay_stored, ни device_applied. STORED B создаёт только peer_reported_stored. Даже если B успешно переслал Relay, gateway не может создать E2EE receipt. Received receipt связывается с исходным message_id и authenticated target device.

Для AC-12: crash после резерва counters 1..1024 означает, что следующий процесс начинает не раньше 1025, даже если отправил только counter 1. Новый counter для retry не меняет delivery_id, bundle или срок. Программный reset counter без нового key является провалом.

Для AC-15 нужны измерения, а не обязательное универсальное число километров/сообщений в минуту. Составить таблицу из модели платы, firmware, RF profile, hops, envelope bytes, fragments, TX airtime, end-to-end latency, retries и failures. Отсутствие hardware означает, что AC-15 ещё не выполнен.

## Выход из этапов

1. Contract-ready: схемы/фикстуры согласованы; каждый C-ID имеет owner и consumer.
2. IP-ready: AC-01–09, AC-18/19 пройдены на synthetic provider; это не утверждение E2EE-ready.
3. Crypto-ready: SEC-01 выбран и AC-07/17 пройдены с реальным provider; есть security review.
4. Radio-ready: AC-10–15 пройдены на железе с реальным E2EE, включая требуемый control traffic.
5. Pilot-ready: gates из [C-08](../contracts/v0.1/ops-and-security.md), SEC-02 и эксплуатация нескольких операторов.

Пройти schema validator и назвать все AC успешными нельзя. Каждый отчёт явно различает verified, failed, blocked и not-run.
