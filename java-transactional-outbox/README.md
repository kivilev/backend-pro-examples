# java-transactional-outbox

Сохраняем заказ в PostgreSQL и сообщаем о нём в Kafka. Две записи в две системы, одной транзакцией их не накрыть (dual write). Пример показывает три подхода и что с каждым происходит, если сервис падает в неудачный момент.

Серия постов в Telegram: ссылки появятся здесь после публикации.

## Кейсы и тесты

Все тесты в [DualWriteTest](src/test/java/ru/backendpro/outbox/DualWriteTest.java), PostgreSQL 18 и Kafka поднимаются в Docker.

| Кейс | Код | Тест | Что доказывает |
|---|---|---|---|
| 1. `send` внутри `@Transactional` | `CheckoutService.checkoutNaive` | `case1_sendInsideTransaction_eventWithoutOrder` | коммит упал, а событие в Kafka уже ушло |
| 2. `@TransactionalEventListener` | `CheckoutService.checkoutWithListener`, `OrderCreatedListener` | `case2_listenerAfterCommit_works` | без сбоев событие уходит после коммита |
| | | `case2_crashBetweenCommitAndSend_eventLostAndCallerSeesSuccess` | упали между коммитом и отправкой: заказ есть, события нет, а вызывающий метод даже не получил исключение |
| 3. Transactional Outbox | `CheckoutService.checkoutWithOutbox`, `OutboxRelay` | `case3_outboxRollback_noOrderNoEvent` | откат: нет ни заказа, ни события |
| | | `case3_outboxRelay_publishesAndMarks` | relay отправил событие и пометил строку |
| | | `case3_relayCrashAfterSend_duplicateOnRestart` | relay упал после отправки: после рестарта событие уходит второй раз (дубль) |

Падение сервиса имитирует `CrashSwitch`. В проде такого класса нет, он нужен только тестам.

## Часть 2. Несколько воркеров и порядок событий

Сервис запущен в нескольких экземплярах, relay работает в каждом. Тесты в [OrderingTest](src/test/java/ru/backendpro/outbox/OrderingTest.java): у заказа два события, `OrderCreated` и `OrderPaid`. Воркер A замирает с заблокированной строкой (`RelayPause`, только для тестов), воркер B в это время делает свой проход, поэтому гонка воспроизводится каждый раз.

| Кейс | Код | Тест | Что доказывает |
|---|---|---|---|
| Проблема: только `SKIP LOCKED` | `ConcurrentOutboxRelay.publishSkipLocked`, `OutboxRepository.lockNextBatch` | `problem_skipLockedTwoWorkers_paidBeforeCreated` | B перепрыгнул строку A: в Kafka `OrderPaid` раньше `OrderCreated` |
| 1. Один relay | `publishAsSingleRelay`, `tryRelayLock` (`pg_try_advisory_xact_lock`) | `fix1_singleRelay_secondInstanceWaits` | пока блокировка у A, B ничего не отправляет |
| 2. Заказы закреплены за воркерами | `publishOwnShare`, `lockOwnShare` (`aggregate_id % N`) | `fix2_ordersPinnedToWorkers_otherWorkerDoesNotTouchThem` | чужой заказ воркер не трогает |
| 3. Не обгоняем свой заказ | `publishInOrder`, `lockNextBatchInOrder` (`not exists`) | `fix3_doNotOvertakeOwnOrder_paidWaitsForCreated` | B не берёт `OrderPaid`, пока `OrderCreated` не отправлен |
| | | `fix3_sendFailed_nextWorkerRetriesCreatedNotPaid` | отправка у A упала: следующий проход берёт снова `OrderCreated`, а не `OrderPaid` |

Для варианта 3 в проде нужен индекс, иначе `not exists` читает всю таблицу:

```sql
create index on outbox (aggregate_id, id) where published_at is null;
```


## Часть 3. Дубли и идемпотентный получатель

Outbox доставляет событие «хотя бы один раз»: relay может отправить его повторно (тест `case3_relayCrashAfterSend_duplicateOnRestart` выше), а consumer может прочитать сообщение ещё раз, если упал до коммита оффсета. Защищается получатель - сервис доставки. Relay кладёт id события в заголовок `event-id` (`OutboxMessages`), получатель записывает этот id в `processed_events` в той же транзакции, что и доставку. Тесты в [DuplicatesTest](src/test/java/ru/backendpro/outbox/DuplicatesTest.java).

| Кейс | Код | Тест | Что доказывает |
|---|---|---|---|
| Проблема: обработка без проверки | `DeliveryService.handleNaive` | `problem_duplicateDelivered_twoShipments` | одно событие дважды - две доставки |
| Решение: id события в той же транзакции | `DeliveryService.handle`, `ProcessedEventRepository.markProcessed` (`on conflict do nothing`) | `fix_processedEventInSameTransaction_oneShipment` | повтор упирается в первичный ключ, доставка одна |
| | | `fix_twoDuplicatesAtOnce_oneShipment` | два повтора одновременно: обработал один, второй insert дождался коммита первого и получил конфликт |
| | | `fix_crashAfterShipment_retryProcessesOnce` | упали до коммита: откатилась и отметка, повтор обрабатывает событие |
| Ошибка: отметка в отдельной транзакции | `DeliveryService.handleMarkFirst` | `pitfall_markInSeparateTransaction_crashLosesEvent` | отметка закоммичена, обработка упала: повтор пропускает событие, доставки нет |
| Целиком через Kafka | `DeliveryListener` | `endToEnd_relayDuplicate_listenerCreatesOneShipment` | relay отправил событие дважды, listener создал одну доставку |

Оффсет Spring Kafka коммитит после выхода из listener (по умолчанию `AckMode.BATCH`), то есть уже после коммита транзакции в базе.

## Что упрощено

- `OutboxRelay` один и забирает пачку до 100 событий в одной транзакции; несколько воркеров - в `ConcurrentOutboxRelay` (часть 2), там методы - один проход шедулера для каждого способа.
- Порядок в варианте 3 держится по `id`. Если два события одного заказа пишут две параллельные транзакции, `id` может не совпасть с порядком коммитов; в примере события заказа пишутся по одному, в проде строку заказа блокируют на время изменения.
- В варианте 2 `aggregate_id` - положительное число; для UUID нужен хэш.
- Транзакция в базе открыта, пока relay ждёт ack от Kafka: в проде пачку держат маленькой и ставят таймаут на отправку.
- Сервис доставки живёт в том же приложении и той же базе, в жизни это отдельный сервис со своей базой. Таблицу `processed_events` в проде чистят по сроку (дольше, чем может прийти повтор).
- Схема создаётся Hibernate (`ddl-auto: create-drop`), в проде - миграции (Flyway/Liquibase).

## Запуск

```bash
mvn verify            # тесты + проверка форматирования
mvn spotless:apply    # отформатировать код по Google Java Style
```
