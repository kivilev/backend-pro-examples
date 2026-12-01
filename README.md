# backend-pro-examples

Запускаемые примеры к постам Дениса Кивилёва про Java, Kotlin, Spring и базы данных. Каждый пример - самостоятельный проект с тестами на настоящей инфраструктуре (Testcontainers): код из поста можно запустить и проверить, что он ведёт себя именно так, как написано.

## Примеры

| Папка | Тема |
|---|---|
| [java-transactional-outbox](java-transactional-outbox) | Dual write: почему событие в Kafka теряется или уходит без заказа, и как это решает Transactional Outbox |

## Как запустить

Нужны JDK 21, Maven и Docker (для Testcontainers).

```bash
cd java-transactional-outbox
mvn verify
```

## Правила кода

[CODE-STYLE.md](CODE-STYLE.md): Google Java Style / Google Kotlin style guide + правила для примеров.

## Где автор

- Telegram: [Oracle Developer](https://t.me/oracle_dbd)
- [YouTube](https://www.youtube.com/@pro_backendD) · [LinkedIn](https://linkedin.com/in/kivilev)

Лицензия MIT.
