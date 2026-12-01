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

## Что упрощено

- Relay один и забирает пачку до 100 событий в одной транзакции. Несколько воркеров и порядок событий - следующий пост серии.
- Дубли на стороне получателя не обрабатываются - тоже отдельный пост.
- Схема создаётся Hibernate (`ddl-auto: create-drop`), в проде - миграции (Flyway/Liquibase).

## Запуск

```bash
mvn verify            # тесты + проверка форматирования
mvn spotless:apply    # отформатировать код по Google Java Style
```
