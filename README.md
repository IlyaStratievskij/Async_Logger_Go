## Оглавление

- [Введение](#введение)
- [Архитектура](#архитектура)
- [Структура проекта](#структура-проекта)
- [Пример кода](#пример-кода)
- [Рекомендации по использованию](#рекомендации-по-использованию)
- [Ограничения, допущения, обработка ошибок](#ограничения-допущения-обработка-ошибок)
- [API функций](#api-функций)
- [Структура данных](#структура-данных)
- [Описание кода](#описание-кода)
- [Инструкции по сборке и использованию](#инструкции-по-сборке-и-использованию)
- [Запуск](#запуск)
- [Возможные расширения](#возможные-расширения)

## Введение

Лёгкий асинхронный логгер для Go с буферизацией, безопасным завершением, структурированными полями и (опциональной) отправкой логов в Grafana Loki. Подходит для микросервисов: минимальный API, интерфейс `ILogger` для подмены, безопасная работа при высокой нагрузке.

**Ключевые особенности:**
- Асинхронная запись без блокировок основного потока
- Безопасное завершение без потери данных
- Структурированные JSON-логи с контекстной информацией
- Опциональная отправка в Grafana Loki
- Гибкая настройка вывода (файл/консоль)
- Поддержка уровней логирования с динамическим изменением


## Архитектура

- **AsyncLogger**: неблокирующая запись в каналы, фоновые горутины для вывода в stdout/файл и (опционально) отправки в Loki.
- **Буферизация**: каналы `msgCh` и `lokiCh` с настраиваемым размером.
- **Уровни логирования**: TRACE, DEBUG, INFO, WARN, ERROR с динамическим `SetLevel`.
- **Безопасный shutdown**: `Sync()` подаёт сигнал остановки через `shouldStop`, дренирует очереди и сбрасывает буферы (без дедлоков и паник).
- **Контекст**: системная информация, идентификаторы запроса/текущего воркера, префиксы.
- **Метрики**: счётчик дропнутых сообщений `GetDropped()` для мониторинга.


## Структура проекта

```
go_logger/
  go.mod
  pkg/logger/
    api.go         # публичная фабрика New(cfg) (возвращает интерфейс ILogger)
    types.go       # реэкспорт типов и утилит (Config, Field, SystemInfo, ShouldLog)
  internal/
    domain/
      ilogger.go   # интерфейс ILogger
      models.go    # Config, Field, SystemInfo, Prefix
    worker/
      async_logger.go  # реализация AsyncLogger, горутины writer/lokiSender
```


## Пример кода

```go
package main

import (
    "context"
    "logger/pkg/logger"
)

func main() {
    cfg := logger.Config{
        FilePath:       "logs",             // директория для хранения логов
        ServerName:     "myservice",        // префикс имени файла, получится logs/myservice_YYYY-MM-DD_HH-MM-SS_PID.log
        BufferSize:     1024,
        DropWhenFull:   true,               // не блокироваться при переполнении очереди
        MinLevel:       logger.Info,        // 3 (INFO)
        AddSource:      true,               // добавить файл:строка в поля
        WriteToFile:    true,               // записывать в файл
        WriteToConsole: true,               // записывать в консоль
        LokiEndpoint:   "http://127.0.0.1:3100/loki/api/v1/push", // опционально
    }

    log, err := logger.New(cfg)
    if err != nil { panic(err) }
    defer log.Sync()

    ctx := context.Background()
    ctx = logger.WithSystemInfo(ctx, logger.SystemInfo{
        ComputerId:  "host-01",
        ClusterID:   "cluster-eu",
        ServiceName: "my-service",
        Environment: "dev",
    })

    ctx = logger.WithCurrentID(ctx, "worker#1")

    log.Info(ctx, "service started")
    log.Debug(ctx, "doing work", logger.Field{Key: "task", Val: 42})

    req := logger.WithRequestID(ctx, "req-abc")
    req = logger.WithLogPrefix(req, "handler_%s", "process")
    log.Warn(req, "slow call", logger.Field{Key: "duration_ms", Val: 1200})

    log.Error(ctx, "failed to connect", logger.Field{Key: "error", Val: context.DeadlineExceeded})
}
```


## Рекомендации по использованию

### 1. Используйте логгер как поле структуры

**Рекомендуется:** объявлять логгер как поле структуры для удобного использования во всех методах.

```go
type UserService struct {
    logger logger.ILogger
    // другие поля
}

func NewUserService(log logger.ILogger) *UserService {
    return &UserService{logger: log}
}

func (s *UserService) ProcessUser(ctx context.Context, userID string) {
    s.logger.Info(ctx, "processing user", logger.Field{Key: "user_id", Val: userID})
    // ...
}
```

**Почему:**
- Не нужно передавать логгер через каждый метод
- Легче тестировать (можно подменить на mock)
- Соответствует принципу dependency injection

### 2. Предварительная проверка уровня логирования

Для дорогостоящих операций (формирование больших структур, сериализация) проверяйте уровень перед выполнением:

```go
if logger.ShouldLog("DEBUG", minLevel) {
    // дорогостоящие вычисления только если нужно логировать
    complexData := buildComplexData()
    log.Debug(ctx, "complex operation", logger.Field{Key: "data", Val: complexData})
}
```

### 3. Мониторинг потерянных сообщений

При использовании `DropWhenFull: true` регулярно проверяйте метрику:

```go
// Периодически проверяйте (например, в healthcheck endpoint)
dropped := log.GetDropped()
if dropped > 0 {
    // Отправьте алерт или логируйте в мониторинг
    metrics.IncCounter("logger.dropped_messages", dropped)
}
```

### 4. Контекстная информация

Используйте контекст для передачи идентификаторов и префиксов:

```go
// В начале запроса
ctx = logger.WithRequestID(ctx, generateRequestID())
ctx = logger.WithLogPrefix(ctx, "user_%s", userID)

// Все логи в этом контексте будут иметь request_id и префикс
log.Info(ctx, "operation started")
```

### 5. Правильное завершение

Всегда вызывайте `Sync()` при завершении приложения:

```go
func main() {
    log, _ := logger.New(cfg)
    defer log.Sync()  // гарантирует, что все буферы сброшены
    
    // ваша логика
}
```

### 6. Именование файлов логов

Имя файла формируется как: `FilePath/ServerName_YYYY-MM-DD_HH-MM-SS_PID.log`

- `FilePath` — директория для хранения логов (по умолчанию "logs")
- `ServerName` — префикс имени файла (по умолчанию "app")
- `YYYY-MM-DD_HH-MM-SS` — время запуска логгера
- `PID` — ID процесса (помогает различать логи нескольких экземпляров на одной машине)

Пример: при `FilePath: "logs"` и `ServerName: "myservice"` получится файл `logs/myservice_2025-01-15_14-30-45_12345.log`

### 7. Выбор между файлом и консолью

- **Продакшен**: обычно `WriteToFile: true, WriteToConsole: false` (логи собираются через log shipper)
- **Разработка**: `WriteToFile: true, WriteToConsole: true` (удобно видеть логи в реальном времени)
- **Docker/Kubernetes**: `WriteToFile: false, WriteToConsole: true` (логи идут в stdout, собираются системой)


## Ограничения, допущения, обработка ошибок

- **DropWhenFull**:
  - `true`: при переполнении очереди записи не блокируются, сообщения дропаются (счетчик `dropped` доступен через `GetDropped()`).
  - `false`: запись блокируется, пока место не освободится (надёжнее, но может замедлять критические пути).
- **Loki отправка — best effort**: ошибки сети не блокируют приложение; HTTP-ответы не приводят к ошибкам в логгере.
- **Shutdown**: `Sync()` дожидается завершения фоновых горутин, дренирует очереди и сбрасывает буферы; повторный вызов вернёт `ErrClosed`.
- **Уровни**: уровни логирования задаются числом (1=TRACE, 2=DEBUG, 3=INFO, 4=WARN, 5=ERROR). Можно использовать константы `logger.Trace`, `logger.Debug`, `logger.Info`, `logger.Warn`, `logger.Error`.
- **Таймауты**: отправка в Loki — 3s таймаут на запрос.
- **Имя файла**: автоматически формируется как `FilePath/ServerName_TIMESTAMP_PID.log`; если `FilePath` пустой, используется "logs"; если `ServerName` пустой, используется "app".


## API функций

Интерфейс `ILogger` (для внедрения в сервисы):

```go
type ILogger interface {
    Trace(ctx context.Context, msg string, fields ...Field)
    Debug(ctx context.Context, msg string, fields ...Field)
    Info(ctx context.Context, msg string, fields ...Field)
    Warn(ctx context.Context, msg string, fields ...Field)
    Error(ctx context.Context, msg string, fields ...Field)
    SetLevel(level string)      // динамическое изменение минимального уровня
    GetDropped() uint64          // количество дропнутых сообщений
    Sync() error                 // безопасное завершение с flush буферов
}
```

Фабрика:

```go
func New(cfg Config) (ILogger, error)
```

Утилита проверки уровня:

```go
func ShouldLog(level, min string) bool
// Пример: logger.ShouldLog("DEBUG", "INFO") // вернёт false
```


## Структура данных

```go
type Config struct {
    FilePath       string // директория для хранения логов (по умолчанию "logs")
    ServerName     string // префикс имени файла (по умолчанию "app")
    BufferSize     int    // размер очереди сообщений
    DropWhenFull   bool   // true — дропать при переполнении, false — блокировать
    MinLevel       int    // 1=TRACE, 2=DEBUG, 3=INFO, 4=WARN, 5=ERROR (по умолчанию 3)
    AddSource      bool   // добавлять source (file:line) в поля
    WriteToFile    bool   // записывать в файл
    WriteToConsole bool   // записывать в консоль (stdout)
    LokiEndpoint   string // если непустой — отправлять в Loki (HTTP POST)
}

type Field struct {
    Key string
    Val any
}

type SystemInfo struct {
    ComputerId  string
    ClusterID   string
    ServiceName string
    Environment string
}
```

Утилиты для контекста:

```go
func WithSystemInfo(ctx context.Context, info SystemInfo) context.Context
func WithCurrentID(ctx context.Context, id string) context.Context
func WithRequestID(ctx context.Context, id string) context.Context
func WithLogPrefix(ctx context.Context, format string, values ...any) context.Context
```


## Описание кода

- `pkg/logger/api.go` — публичная точка входа; фабрика `New` скрывает конкретную реализацию.
- `pkg/logger/types.go` — реэкспорт типов и утилит для публичного API.
- `internal/domain/ilogger.go` — интерфейс `ILogger` и контекстные ключи/вспомогательные функции.
- `internal/domain/models.go` — `Config`, `Field`, `SystemInfo`, `Prefix`.
- `internal/worker/async_logger.go` — основная логика: каналы, writer, lokiSender, безопасный shutdown, уровни.


## Инструкции по сборке и использованию

### Внутри monorepo (как в примере)

В `test_service/go.mod`:

```go
require logger v0.0.0
replace logger => ../go_logger
```

Импорт и использование:

```go
import "logger/pkg/logger"

log, err := logger.New(cfg)
```

### Loki и Grafana локально

- Поднимите Loki и Grafana из корня репо (файл `docker-compose.yml` уже есть):

```bash
docker compose up -d loki grafana
```

- В `Config.LokiEndpoint` используйте `http://127.0.0.1:3100/loki/api/v1/push`.
- Promtail не обязателен (логгер сам пушит в Loki). Если нужен tail системных логов — добавьте promtail.


## Запуск

### 1) Поднять Loki и Grafana через docker-compose

В корне репозитория есть `docker-compose.yml` с сервисами `loki` и `grafana`.

```bash
docker compose up -d loki grafana
```

- Loki: `http://127.0.0.1:3100`
- Grafana: `http://127.0.0.1:3000` (логин/пароль: admin/admin)

### 2) Запустить тестовый сервис

```bash
cd test_service
go run ./...
```

Сервис создаст файл `logs/testservice_YYYY-MM-DD_HH-MM-SS_PID.log` и при указанном `LokiEndpoint` будет публиковать логи в Loki.

### 3) Посмотреть логи в Grafana

1. Откройте Grafana: `http://127.0.0.1:3000`.
2. Источник данных Loki (если требуется): URL `http://loki:3100`.
3. В Explore выполните запрос по меткам, например:

```
{service="test-service"}
```

Можно фильтровать по `env`, `level`, `cluster` и т.п.


## Возможные расширения

- Экспорт метрик (`GetDropped()`, отправлено/ошибок Loki) в Prometheus.
- Ретраи с экспоненциальным бэкоффом для Loki при 5xx/сетевых ошибках.
- Поддержка дополнительных sink'ов (Kafka, NATS, S3) через абстракцию интерфейса.
- Форматирование логов по шаблону, поддержка OpenTelemetry (trace/span id).
- Ротация файлов логов по размеру/времени (вместо timestamp в имени).
- Метод `GetLevel()` для получения текущего минимального уровня логирования.
