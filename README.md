# Sandbox Worker

Локальная песочница читает `RunRequest` из Kafka, запускает Python/pytest и Go/go test через go-judge и пишет `RunResult` обратно в Kafka.

## Local Docker Compose

По умолчанию compose поднимает:

- Kafka: `localhost:29092` с внутренним адресом `kafka:9092`.
- go-judge и Go-компилятор: доступны только внутри сети Compose.
- sandbox-worker: health `http://localhost:8080/healthz`, readiness `http://localhost:8080/readyz`, metrics `http://localhost:9090/metrics`.

Опционально:

- Redpanda Console: профиль `ui`, `http://localhost:8088`.
- Prometheus: профиль `observability`, `http://localhost:9091`.

### Настройка

Для дефолтов ничего создавать не нужно. Если надо поменять порты, образы или имена топиков, используй `.env.example` как шаблон:

```powershell
Copy-Item .env.example .env.local
```

Скрипты читают локальные env-файлы в таком порядке: текущие переменные процесса, затем `.env.local`, затем `.env`, затем встроенные defaults. `.env.local` и `.env` не попадают в git.

Сервисный конфиг worker берется из `configs/local.yaml`, но compose переопределяет ключевые значения через env:

- `SANDBOX_KAFKA_BROKERS=kafka:9092`
- `SANDBOX_EXECUTOR_TYPE=gojudge`
- `SANDBOX_GOJUDGE_BASE_URL=http://gojudge:5050`
- `SANDBOX_GOJUDGE_COMPILER_URL=http://gojudge-compiler:5050`
- `SANDBOX_FEATURE_GOJUDGE_EXECUTOR=true`
- `SANDBOX_FEATURE_FAKE_EXECUTOR=false`

### Запуск

```powershell
.\scripts\dev-up.ps1
```

Для тестов с хоста можно открыть runner и компилятор на loopback:

```powershell
.\scripts\dev-up.ps1 -WithGoJudgeHost
```

С UI:

```powershell
.\scripts\dev-up.ps1 -WithUI
```

С Prometheus:

```powershell
.\scripts\dev-up.ps1 -WithPrometheus
```

With MinIO object storage:

```powershell
.\scripts\dev-up.ps1 -WithObjectStorage
```

Через Make:

```powershell
make dev-up
make dev-up-ui
make dev-up-observability
make dev-up-object-storage
```

### Отдельный образ Python и Go

Target `python-go-runner` содержит Python 3.12.16, pytest 9.2.0 и Go 1.26.11 для пользовательских решений. Worker и служебные бинарники собираются Go 1.27.4; версия компилятора в существующих наборах тестов сохранена.
Он собирается отдельно и не меняет образы в Compose или релизном манифесте:

```sh
docker build -f deployments/docker/Dockerfile.gojudge-runtime --target python-go-runner -t overmindv/sandbox-gojudge-python-go:local .
sh scripts/test-compiled-live.sh python-go
```

Этот target не поддерживает контракт SQLite 3.46.1: системная библиотека имеет
версию 3.54.1. Для SQLite и остальных языков сохраняются прежние targets.
Без `--target` по-прежнему собирается `runner`. Выбор нового образа для кандидата
выполняется отдельно после проверки совместимости.

### Topics

Compose запускает `kafka-topics` один раз при старте. Отдельно пересоздать/проверить topics можно так:

```powershell
.\scripts\kafka-create-topics.ps1
```

Создаются:

- `code-execution.requests.v1`
- `code-execution.retry.v1`
- `code-execution.results.v1`
- `code-execution.events.v1`
- `code-execution.deadletter.v1`

### PostgreSQL component-тесты

`make ctest` запускает fencing, crash/replay и проверку изоляции fixture.
`COMPONENT_TEST_DSN` должен быть явным URL `postgres://` или `postgresql://`
с пользователем, одним host и именем отдельной БД вида `sandbox_test`.
Имя содержит только строчные ASCII-буквы, цифры и `_`, заканчивается на `_test`
и занимает не более 63 байт. `sslmode` указывается явно: `disable`, `require`,
`verify-ca` или `verify-full`. Для TLS также разрешены `sslrootcert`, `sslcert`,
`sslkey`. Остальные query-параметры, повторы параметров и keyword/service DSN
не принимаются. Перед запуском убери `PGSERVICE` и `PGSERVICEFILE` из окружения.

Каждый fixture создает собственную случайную схему и применяет миграцию только
в ней. Helper задает `search_path`, таймаут подключения 5 секунд, SQL 15 секунд,
ожидание lock 2 секунды, setup 1 минуту и cleanup 10 секунд. Он возвращает
зарегистрированный pgx config для всех подключений store. Не подставляй этот DSN
в другой процесс: регистрация действует только внутри процесса тестов.

Не направляй тесты на общую БД, даже с подходящим именем. Проверка имени не может
определить назначение сервера. Используй отдельную тестовую роль и временный
PostgreSQL, как в CI. Helper удаляет только созданную им схему; БД и тома не удаляет.
Тест потери соединения проверяет database, schema и application name перед
завершением собственного backend.

### End-to-End

После старта stack:

```powershell
.\scripts\load-test.ps1
.\scripts\load-test.ps1 -Language go
```

Скрипт отправляет валидный Python или Go job в `code-execution.requests.v1`, читает `code-execution.results.v1` и завершится с кодом `0`, если результат `passed`.

### Диагностика

```powershell
docker compose ps
docker compose logs -f sandbox-worker
docker compose logs -f gojudge
docker compose logs -f kafka
```

Остановка:

```powershell
docker compose down
```

С удалением локальных данных Kafka/Prometheus:

```powershell
docker compose down -v
```
