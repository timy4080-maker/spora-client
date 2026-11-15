# Expiry и подтверждение хранения, C-03

Уточнение для интеграции реализаций, согласованное с baseline [invariants](../specification/docs/contracts/v0.1/invariants.md) и [relay](../specification/docs/contracts/v0.1/relay.md). Замороженный пакет не изменяется.

Relay MUST вернуть `StorageReceipt.expires_at_ms` равным `MessagePut.expires_at_ms` без изменения. Если запрос выходит за локальное окно хранения, Relay возвращает `EXPIRED` либо `RETENTION_LIMIT`. Клампинг expiry запрещён. Точный повтор возвращает исходные accepted/expiry, включая state=consumed; новый срок требует новой операции. Core сверяет срок receipt с сохранённым payload, а на входе — с аутентифицированным deliver_before_ms. Часы Relay могут привести к отказу, но не разрешают менять сохранённые bytes или срок retry.

StorageReceipt в этом HTTP-контракте не имеет отдельной подписи. Его происхождение проверяет транспорт: явный доверенный TLS CA для сетевого Relay; локальный synthetic CLI допускает только loopback HTTP. Digest удостоверяет привязку к envelope, но не личность сервера. Relay ACK не доказывает применение сообщения устройством.

Временные ответы могут содержать `retry_after_ms`. Адаптер читает ограниченный error body, сохраняет неотрицательный минимум в `Error::RetryAfter`, а worker не резервирует новую попытку раньше указанного времени. Минимум сервера может быть больше 30 секунд; 30 секунд ограничивает только jitter. Переполнение времени насыщается, отрицательный/нечисловой минимум даёт BINDING_MISMATCH.
