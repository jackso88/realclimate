# Интеграционные тесты

## Запуск

```bash
docker compose -f deploy/docker/compose.test.yaml run --build --rm tests
docker compose -f deploy/docker/compose.test.yaml down --volumes
```

Контейнер `tests` (`deploy/docker/Dockerfile.test`) прогоняет unit-тесты, затем
интеграционные и печатает общее покрытие по веткам. Рядом поднимаются Kafka
(SASL_SSL, те же скрипты сертификатов и брокера, что в проде), Postgres 17 и
Redis. Файл `.env` не нужен.

## Правила

- Все тесты идут в одном тестовом контейнере, окружение описано в отдельном
  compose для тестов.
- Интеграционные тесты и общие фикстуры лежат в `tests/integration/`.
- `backup.sh` запускается прямо в тестовом контейнере клиентом Postgres 17.
  Сборка образа бэкапа и проверка cron — отдельный шаг CI.
- Покрытие по веткам, включая подпроцессы сервисов (завершение по SIGTERM),
  объединяется с unit-тестами.
- В CI один job для интеграционных тестов; проверка `alembic check` остаётся.
- Внешние сервисы (CMS, Google, Telegram, SMTP) — только фейки. Репозиторий
  публичный: никаких реальных секретов.
- Боевой код не меняется без согласования. Найденные баги сначала показываются
  владельцу.

## Как писать тесты

- `make_database(migrated=True)` — временная база на тестовом Postgres.
- `redis_url` — пустая база Redis.
- `start_service("app.<...>")` — сервис отдельным процессом: `wait_for(текст)`
  ждёт строку в логе, `terminate()` шлёт SIGTERM и возвращает код выхода.
  Окружение процесса наследуется, переменные `COVERAGE_*` убирать нельзя.
- Сеть тестового compose закрыта наружу (`internal: true`), поэтому фейки
  запускаются внутри тестового контейнера.
- Топики на тестовом брокере заранее не создаются (автосоздание выключено):
  тест создаёт нужные ему сам.

## Известные проблемы

- Kafka-воркеры и scheduler не обрабатывают SIGTERM. Отдельным процессом они
  умирают от сигнала без блоков `finally` (consumer не закрывается, heartbeat не
  останавливается). В контейнере сервис — PID 1, там SIGTERM просто
  игнорируется, и `docker stop` добивает процесс SIGKILL по таймауту. Тест
  `test_sigterm_shuts_a_service_down_gracefully` помечен `xfail(strict=True)`;
  после исправления пометку нужно убрать.

## План

1. Каркас (готово): контейнер, compose, перенос тестов Kafka TLS и бэкапа.
2. `db_service`, `analytics`, `restore`.
3. `downloader_reference` → `core`.
4. `admin_auth`, `downloader_current`, `uploader`, `rate_limiter`.
5. `scheduler`, `health_monitor`, `notifications`.
6. `dashboard` и PDF.
7. Сквозной сценарий, порог покрытия, smoke compose.
