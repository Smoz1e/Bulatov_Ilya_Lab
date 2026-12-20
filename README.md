# Trip Service

Сервис управления поездками. Выполнен в рамках лабораторных работ 1–4 курса Go.

## Требования

- Go 1.27 или новее;
- Docker Desktop;
- `protoc` для генерации protobuf;
- `tripgoctl`, доступный в `PATH`.

## Запуск

1. Поднять локальное окружение с PostgreSQL, Push Service и Redpanda:

   ```bash
   tripgoctl cluster start
   tripgoctl environment start
   tripgoctl connect
   ```

2. Убедиться, что в `.env` есть все переменные из `.env.example`. Значение
   `DATABASE_URL`, созданное `tripgoctl`, заменять не нужно.

3. Применить миграции и запустить сервис:

   ```bash
   make migrate
   make run
   ```

По умолчанию сервис слушает `http://localhost:8080`.

## Команды

| Команда | Назначение |
| --- | --- |
| `make generate` | сгенерировать код из OpenAPI и protobuf |
| `make migrate` | применить миграции PostgreSQL |
| `make run` | запустить сервис |
| `make test` | запустить тесты с race detector |
| `make test-integration` | запустить интеграционные тесты PostgreSQL и Kafka |
| `make lint` | проверить код конфигурацией курса |

Дополнительно проект можно собрать командой:

```bash
go build ./...
```

## Переменные окружения

| Переменная | Назначение |
| --- | --- |
| `HTTP_ADDR` | адрес HTTP-сервера |
| `GRPC_ADDR` | адрес gRPC-сервера |
| `BROKER_BROKERS` | адреса брокеров через запятую |
| `TRIP_EVENTS_TOPIC` | топик событий поездок |
| `TRIP_COMMANDS_TOPIC` | топик команд создания поездок |
| `TRIP_COMMANDS_DLQ_TOPIC` | топик необработанных команд |
| `CONSUMER_GROUP` | группа потребителей |
| `LOG_LEVEL` | уровень логирования |
| `SHUTDOWN_TIMEOUT` | максимальное время graceful shutdown |
| `HTTP_READ_TIMEOUT` | таймаут чтения запроса |
| `HTTP_READ_HEADER_TIMEOUT` | таймаут чтения заголовков |
| `HTTP_WRITE_TIMEOUT` | таймаут записи ответа |
| `HTTP_IDLE_TIMEOUT` | таймаут простоя соединения |
| `DATABASE_URL` | строка подключения к PostgreSQL |
| `DATABASE_MAX_CONNS` | максимальное число соединений в пуле |
| `DATABASE_MIN_CONNS` | минимальное число соединений в пуле |
| `DATABASE_MAX_CONN_LIFETIME` | максимальное время жизни соединения |
| `DATABASE_CONNECT_TIMEOUT` | таймаут подключения и начального Ping |
| `DATABASE_QUERY_TIMEOUT` | таймаут SQL-запроса |
| `OTEL_SERVICE_NAME` | имя сервиса в telemetry |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | адрес OTLP collector |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | протокол экспорта OTLP |
| `OTEL_RESOURCE_ATTRIBUTES` | дополнительные атрибуты ресурса |
| `OTEL_TRACES_SAMPLER` | стратегия сэмплирования трейсов |
| `POSITION_CHECK_INTERVAL` | интервал проверки поездок, по умолчанию 30s |
| `POSITION_STALE_AFTER` | время без координат до опроса, по умолчанию 60s |
| `POSITION_WORKERS` | число воркеров, по умолчанию 4 |
| `POSITION_QUEUE_SIZE` | размер очереди, по умолчанию 100 |
| `PUSH_GRPC_ADDR` | адрес gRPC Push Service из окружения |
| `PUSH_REQUEST_TIMEOUT` | таймаут запроса к Push Service, по умолчанию 1s |

Пример безопасных значений находится в `.env.example`. Локальный `.env` не
коммитится.

`HTTP_READ_TIMEOUT`, `HTTP_READ_HEADER_TIMEOUT`, `HTTP_WRITE_TIMEOUT` и
`HTTP_IDLE_TIMEOUT` можно переопределить через окружение. Если они не заданы,
используются безопасные значения по умолчанию: 5s, 2s, 10s и 60s.

## HTTP API

- `GET /health` — проверка, что процесс запущен;
- `GET /ready` — проверка доступности PostgreSQL;
- `POST /api/v1/trips` — создать поездку;
- `GET /api/v1/trips/{tripId}` — получить поездку;
- `POST /api/v1/trips/{tripId}/finish` — завершить поездку;
- `POST /api/v1/trips/{tripId}/positions` — сохранить координату;
- `GET /api/v1/trips/{tripId}/positions` — получить маршрут.

Контракт API находится в `contracts/openapi/trip-service.openapi.yaml`. Ошибки
бизнес-операций возвращаются в формате `application/problem+json`.

## Архитектура

Зависимости направлены внутрь:

```text
cmd → container → http → usecase → domain
                      ↓
                 repository → infra
```

- `cmd/trip-service` отвечает только за жизненный цикл процесса и graceful shutdown;
- `internal/container` — composition root: создаёт пул, telemetry, репозитории,
  use cases, HTTP-сервер и middleware;
- `internal/domain/trip` содержит сущность поездки, валидацию и переход статуса;
- `internal/usecase/trip` реализует операции создания, получения и завершения;
- `internal/repository/trip` содержит SQL на pgx и squirrel;
- `internal/infra/postgres` создаёт инструментированный pgxpool и менеджер
  транзакций;
- `internal/http/trip` содержит отдельные обработчики операций и преобразование
  между доменной моделью и типами, сгенерированными из OpenAPI.

Интерфейсы зависимостей находятся у потребителей: use case не зависит от
конкретного репозитория, а HTTP-обработчик — от конкретного use case. Точка
сборки с конкретными реализациями одна — `internal/container`.

## Решения

### Уровень изоляции транзакций

Используется `Read Committed` — стандартный уровень изоляции PostgreSQL. Для
создания поездки конкурентность защищена уникальным частичным индексом. Для
завершения поездки строка блокируется через `SELECT FOR UPDATE`. Проверка
статуса и сохранение происходят внутри транзакции, поэтому два запроса не
смогут завершить одну поездку дважды.

### Менеджер транзакций

`TransactionManager.Do` открывает транзакцию и сохраняет её в `context`.
Репозитории берут исполнителя из контекста: внутри `Do` это транзакция, вне неё
— пул соединений. Вложенный вызов `Do` использует уже существующую транзакцию.
При ошибке или panic выполняется rollback, при успешном выполнении — commit.

Создание и завершение поездки записывают изменения в `trips` и
`trip_status_history` в одной транзакции.

### Одна активная поездка у водителя

В PostgreSQL создан уникальный частичный индекс
`trips_driver_active_unique_idx` по `driver_id` для строк со статусом `active`.
Нарушение этого индекса определяется по коду PostgreSQL `23505` и превращается
в HTTP-ошибку `409 driver_busy`.

## Наблюдаемость

Сервис отправляет трейсы и метрики по OTLP/HTTP в окружение `tripgoctl`.
HTTP middleware подключены в порядке `Recover → Tracing → Logging → Metrics →
router`.

- Логи пишутся в stdout в JSON. Для записей внутри спана добавляются `trace_id`
  и `span_id`.
- Для каждого HTTP-запроса записываются метод, шаблон маршрута, статус и
  длительность. Идентификатор поездки не попадает в `http.route`.
- В Jaeger видны HTTP-спан и вложенные спаны pgx для `SELECT`, `INSERT`,
  `UPDATE`, `BEGIN` и `COMMIT`.
- В Prometheus доступны `http.server.request.duration`,
  `http.server.active_requests`, `tripgo.trips.created` и
  `tripgo.trips.completed`.

Перед запуском integration-тестов и проверкой telemetry нужно поднять окружение:

```bash
tripgoctl cluster start
tripgoctl environment start
make migrate
make test-integration
make run
```

После запуска `tripgoctl connect` выводит локальные адреса Grafana, Jaeger и
Prometheus.

## Опрос устаревших поездок

Сканер по таймеру выбирает активные поездки, у которых давно не было координат,
и добавляет их в ограниченную очередь. Фиксированный пул воркеров забирает
задачи из очереди и отправляет запрос в Push Service. Каждая поездка может
находиться в очереди или обработке только один раз. Если координата приходит до
начала обработки, ожидающая задача отменяется. Перед отправкой воркер повторно
проверяет, что поездка всё ещё активна и координата устарела.

Если очередь заполнена, сканер не ждёт свободного места: он пропускает задачу,
записывает предупреждение и увеличивает метрику `tripgo.stale_checks` с
`result=dropped`. Поездка попадёт в выборку на следующем тике, если координаты
по-прежнему не поступят. По умолчанию повторный запрос возможен через 30 секунд.

При остановке сначала завершается HTTP-сервер, затем останавливается сканер.
Воркеры дорабатывают задачи из очереди в пределах `SHUTDOWN_TIMEOUT`, после чего
закрываются клиент Push Service и подключения к базе.

Метрики опроса: `tripgo.stale_checks`, `tripgo.position_requests.queue.size`,
`tripgo.position_requests.workers.active`, `tripgo.position_requests`,
`tripgo.position_requests.duration` и `tripgo.positions.saved`.

## gRPC и сообщения

Сервис принимает gRPC-запросы на `GRPC_ADDR`. Доступны методы `CreateTrip`,
`GetTrip`, `FinishTrip`, `AddPosition` и `ListPositions`. Для изучения API
включены reflection и gRPC health check. Push Service вызывается по gRPC;
адрес задаётся в `PUSH_GRPC_ADDR`, таймаут — в `PUSH_REQUEST_TIMEOUT`.

| Ошибка | Код gRPC |
| --- | --- |
| Ошибка валидации | `INVALID_ARGUMENT` |
| Поездка не найдена | `NOT_FOUND` |
| Поездка завершена | `FAILED_PRECONDITION` |
| Водитель занят | `ALREADY_EXISTS` |
| Внутренняя ошибка | `INTERNAL` |

После завершения поездки сервис публикует JSON-событие в `trip.events.v1`.
Ключ сообщения — `trip_id`, заголовки — `event_type`, `event_id` и
`content-type`. Идентификатор события в заголовке совпадает с идентификатором
в теле.

Команды создания поездки поступают в `trip.commands.v1` с ключом `driver_id`.
Группа потребителей по умолчанию — `trip-service`. `command_id` хранится в
`processed_commands`; запись и создание поездки выполняются в одной транзакции.
Повторная команда не создаёт вторую поездку. Сообщения из одной партиции
обрабатываются по порядку, разные партиции — параллельно.

Некорректная или не обработанная команда отправляется в `trip.commands.v1.dlq`
без изменения тела. В заголовках сохраняются причина, текст ошибки, исходный
топик, партиция, смещение и время. Смещение исходного сообщения подтверждается
после обработки или успешной отправки в DLQ.

Публикация события выполняется после фиксации завершения поездки в базе. Если
сервис остановится между фиксацией и отправкой или брокер будет недоступен,
событие может потеряться. Ожидание публикации ограничено двумя секундами. Для HTTP
завершение поездки ограничено 80% от `HTTP_WRITE_TIMEOUT`, чтобы осталось время
отправить ответ. Ошибка публикации записывается в лог и метрику.
