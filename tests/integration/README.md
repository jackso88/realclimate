# Интеграционные тесты

## Запуск

```bash
docker compose -f deploy/docker/compose.test.yaml run --build --rm tests
docker compose -f deploy/docker/compose.test.yaml down --volumes
```

Контейнер `tests` (`deploy/docker/Dockerfile.test`) прогоняет unit-тесты, затем
интеграционные, печатает общее покрытие по веткам и падает, если оно ниже 98 %.
Рядом поднимаются Kafka (SASL_SSL, те же скрипты сертификатов и брокера, что
в проде), Postgres 17 и Redis. Файл `.env` не нужен.

## Сквозной сценарий

`test_end_to_end.py` проходит весь путь на настоящих сервисах: scheduler →
downloader_reference и downloader_current → core → uploader → CMS, Telegram,
email, analytics и dashboard. Фейковые только внешние системы и часы
планировщика. Второй запуск берёт из CMS то, что залил первый, поэтому
продажи на дашборде считаются по настоящей истории.

## Smoke-проверка основного compose

```bash
sh deploy/docker/smoke.sh
```

Собирает и поднимает `compose.yaml` с фиктивными настройками (`smoke.env`) и
проверяет, что отвечают health dashboard и Kafka UI, все отслеживаемые
сервисы шлют heartbeat, а контейнеры работают без перезапусков. Проект
compose отдельный (`realclimate-smoke`), его тома после проверки удаляются,
`.env` не читается. Имена контейнеров и порты заданы в `compose.yaml`, поэтому
рядом с работающей установкой проверка не запустится. Публичные адреса Google
и Telegram закрыты в `compose.smoke.yaml`. Нужны Docker Compose, `curl` и
`python3`.

## Правила

- Все тесты идут в одном тестовом контейнере, окружение описано в отдельном
  compose для тестов.
- Интеграционные тесты и общие фикстуры лежат в `tests/integration/`.
- `backup.sh` запускается прямо в тестовом контейнере клиентом Postgres 17.
  Сборка образа бэкапа и проверка cron — отдельный шаг CI.
- Покрытие по веткам, включая подпроцессы сервисов (завершение по SIGTERM),
  объединяется с unit-тестами.
- В CI все тесты, порог покрытия и smoke-проверка — в job `tests`, в job
  `checks` только линтеры; проверка `alembic check` остаётся.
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
  тест создаёт нужные ему сам (`kafka_support.ensure_topics`, число партиций
  как в `kafka_init`).
- `start_db_service(url)` — настоящий `db_service` на этой базе; `db_client` и
  `bus` — клиенты, которыми пользуются сервисы.
- `kafka_support.wait_until_consumed(группа, топик)` ждёт, пока сервис
  закоммитит все сообщения: так проверяется, что повтор обработан.
- Сервисы останавливаются по SIGTERM и выходят из consumer group. Убитый
  consumer держит партиции до таймаута сессии и мешает следующему тесту.
- `pipeline` — роли `scheduler`, `downloader_current` и `uploader`; `start_core`
  и `start_reference_downloader` — настоящие сервисы (второй вместе с
  `rate_limiter`).
- `fake_sheet` — Google Sheets: настоящий `gspread`, подменён только HTTP
  транспорт (`google_fake.py`); ошибки API задаются статусом ответа.
- `cms` — фейковая CMS, настоящий HTTP-сервер (`cms_fake.py`). `cms.fail(route,
  Fault(...))` задаёт ошибочный ответ, задержку или обрыв соединения,
  `cms.expire_sessions()` гасит сессии.
- `cms_services` — настоящие `rate_limiter`, `admin_auth`, `downloader_current`
  и `uploader` против этой CMS. После теста группы остальных потребителей
  сдвигаются в конец топиков (`kafka_support.skip_to_end`).
- `telegram` — фейковый Bot API по HTTPS. Сервис запускается командой
  `telegram.command("app.<...>")`: клиент, проверка TLS и повторы настоящие,
  подменён только адрес `api.telegram.org`. `telegram.fail(503, ...)` задаёт
  статусы следующих ответов.
- `smtp` — фейковый SMTP со STARTTLS и авторизацией. `smtp.fail(...)` задаёт
  сбои следующих соединений, `smtp.released.clear()` подвешивает приём письма.
- `start_telegram_limiter` — настоящий `rate_limiter` для отправителей в
  Telegram.
- `seeded_database`, `shared_dashboard` — один `db_service` с короткой историей
  продаж (`dashboard_support.seed_history`) и один `dashboard` на весь модуль.
  Только для читающих тестов: в таком модуле нельзя поднимать второй
  `db_service`, у них общая consumer group.
- `start_dashboard` — настоящий `dashboard` на свободном порту; отчёты печатает
  Chromium из тестового образа. Chart.js в образе ставится той же стадией, что и
  в `Dockerfile.dashboard`.
- `scheduler_clock` — настоящий `scheduler` с часами, начинающимися с
  `FAKE_SCHEDULER_NOW`.

## План

1. Каркас (готово): контейнер, compose, перенос тестов Kafka TLS и бэкапа.
2. `db_service`, `analytics`, `restore` (готово).
3. `downloader_reference` → `core` (готово).
4. `admin_auth`, `downloader_current`, `uploader`, `rate_limiter` (готово).
5. `scheduler`, `health_monitor`, `notifications` (готово).
6. `dashboard` и PDF (готово).
7. Сквозной сценарий, порог покрытия, smoke compose (готово).
