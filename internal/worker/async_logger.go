package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"logger/internal/domain"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

/*
@brief Асинхронный логгер с буферизацией и опциональной отправкой в Loki
Реализует интерфейс ILogger с использованием асинхронной архитектуры:
- Неблокирующая запись через каналы
- Фоновые горутины для записи в файл/консоль и отправки в Loki
- Безопасное завершение с гарантией записи всех сообщений
- Поддержка динамического изменения уровня логирования
@param cfg Конфигурация логгера
@param outFile Файл для записи логов (nil, если WriteToFile=false)
@param stdoutW Буферизованный writer для stdout (nil, если WriteToConsole=false)
@param fileW Буферизованный writer для файла (nil, если WriteToFile=false)
@param msgCh Канал для передачи сообщений в горутину записи
@param lokiCh Канал для передачи сообщений в горутину отправки в Loki (nil, если LokiEndpoint пустой)
@param wg WaitGroup для синхронизации завершения фоновых горутин
@param dropped Счётчик дропнутых сообщений (используется атомарно)
@param shouldStop Канал для сигнализации фоновым горутинам о необходимости остановки
@param closeOnce Гарантирует однократное выполнение закрытия логгера
@param minLevel Минимальный уровень логирования (хранится атомарно для безопасного доступа из разных горутин)
@param httpClient HTTP-клиент для отправки логов в Loki (с таймаутом 3 секунды)
*/
type AsyncLogger struct {
	cfg        domain.Config
	outFile    *os.File
	stdoutW    *bufio.Writer
	fileW      *bufio.Writer
	msgCh      chan []byte
	lokiCh     chan []byte
	wg         sync.WaitGroup
	dropped    uint64
	shouldStop chan struct{}
	closeOnce  sync.Once

	minLevel   atomic.Value
	httpClient *http.Client
}

var ErrClosed = errors.New("logger closed")

/*
@brief Создаёт и инициализирует новый экземпляр асинхронного логгера
Выполняет полную инициализацию логгера: настраивает пути к файлам,
создаёт каналы, открывает файлы (если необходимо), запускает фоновые
горутины для записи и отправки в Loki.
@param cfg Конфигурация логгера. Если BufferSize <= 0, устанавливается 1024. Если MinLevel == 0, устанавливается 3 (INFO). Если FilePath пустой, используется "logs". Если ServerName пустой, используется "app"
@return *AsyncLogger Инициализированный логгер, готовый к использованию
@return error Ошибка инициализации (например, проблемы с созданием директорий или открытием файлов)
@note Фоновые горутины запускаются автоматически. Для корректного завершения всегда вызывайте Sync() при завершении работы приложения
@warning При ошибке инициализации все созданные ресурсы должны быть освобождены вызывающей стороной (если они были созданы)
*/
func NewAsyncLogger(cfg domain.Config) (*AsyncLogger, error) {
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = 1024
	}
	if cfg.MinLevel == 0 {
		cfg.MinLevel = 3 // INFO
	}

	// Проверка: хотя бы один способ вывода должен быть включен
	// Если оба false и LokiEndpoint пустой, логи никуда не будут писаться
	// if !cfg.WriteToFile && !cfg.WriteToConsole && cfg.LokiEndpoint == "" {
	// 	return nil, fmt.Errorf("at least one output must be enabled: WriteToFile, WriteToConsole, or LokiEndpoint must be set")
	// }

	ts := time.Now().Format("2006-01-02_15-04-05")
	pid := os.Getpid()

	// Определяем директорию для логов
	logDir := cfg.FilePath
	if logDir == "" {
		logDir = "logs"
	}

	// Определяем префикс имени файла
	serverName := cfg.ServerName
	if serverName == "" {
		serverName = "app"
	}

	// Формируем полный путь к файлу: директория/ServerName_TIMESTAMP_PID.log
	fileName := fmt.Sprintf("%s_%s_%d.log", serverName, ts, pid)
	filePath := filepath.Join(logDir, fileName)

	// Сохраняем итоговый путь в cfg.FilePath для обратной совместимости
	cfg.FilePath = filePath

	var f *os.File
	var err error
	if cfg.WriteToFile {
		// открываем файл только если нужно писать в файл
		if err := os.MkdirAll(dirOf(cfg.FilePath), 0o755); err != nil {
			return nil, err
		}
		f, err = os.OpenFile(cfg.FilePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, err
		}
	}

	l := &AsyncLogger{
		cfg:        cfg,
		outFile:    f,
		msgCh:      make(chan []byte, cfg.BufferSize),
		httpClient: &http.Client{Timeout: 3 * time.Second},
		shouldStop: make(chan struct{}),
	}
	// создаём буферы только если нужно писать в соответствующие места
	if cfg.WriteToConsole {
		l.stdoutW = bufio.NewWriter(os.Stdout)
	}
	if cfg.WriteToFile && f != nil {
		l.fileW = bufio.NewWriter(f)
	}
	l.minLevel.Store(cfg.MinLevel)
	if cfg.LokiEndpoint != "" {
		l.lokiCh = make(chan []byte, cfg.BufferSize)
		l.wg.Add(1)
		go l.lokiSender()
	}
	l.wg.Add(1)
	go l.writer()
	return l, nil
}

/*
@brief Извлекает директорию из пути к файлу
Возвращает путь к директории, содержащей указанный файл. Поддерживает как Unix-стиль разделителей (/), так и Windows-стиль (\).
@param path Полный путь к файлу
@return string Путь к директории или ".", если путь не содержит разделителей
@note Используется для создания директорий перед открытием файла лога
*/
func dirOf(path string) string {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '/' || path[i] == '\\' {
			return path[:i]
		}
	}
	return "."
}

/*
@brief Фоновая горутина для записи логов в файл и/или консоль
Постоянно читает сообщения из канала msgCh и записывает их в stdout и/или файл
в зависимости от настроек конфигурации. Периодически (раз в секунду) сбрасывает
буферы для гарантии записи данных. При получении сигнала остановки дренирует
оставшиеся сообщения из очереди и завершает работу.
@note Запускается автоматически при создании логгера и работает до вызова Sync()
*/
func (selfAsyncLogger *AsyncLogger) writer() {
	defer selfAsyncLogger.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case b, ok := <-selfAsyncLogger.msgCh:
			if !ok {
				selfAsyncLogger.flush()
				return
			}
			selfAsyncLogger.writeBoth(b)
		case <-ticker.C:
			selfAsyncLogger.flush()
		case <-selfAsyncLogger.shouldStop:
			// при остановке аккуратно вычитаем остаток очереди без блокировок
			for {
				select {
				case b, ok := <-selfAsyncLogger.msgCh:
					if !ok {
						selfAsyncLogger.flush()
						return
					}
					selfAsyncLogger.writeBoth(b)
				default:
					selfAsyncLogger.flush()
					return
				}
			}
		}
	}
}

/*
@brief Фоновая горутина для отправки логов в Grafana Loki
Читает подготовленные JSON payload из канала lokiCh и отправляет их в Loki
через HTTP POST запросы. Использует таймаут 3 секунды на каждый запрос.
Ошибки отправки не блокируют работу логгера. При получении сигнала остановки
дренирует оставшиеся сообщения из очереди и завершает работу.
@note Запускается автоматически при создании логгера, если указан LokiEndpoint
*/
func (selfAsyncLogger *AsyncLogger) lokiSender() {
	defer selfAsyncLogger.wg.Done()
	for {
		select {
		case body := <-selfAsyncLogger.lokiCh:
			if body == nil {
				// защитный случай; не закрываем канал явно
				continue
			}
			selfAsyncLogger.sendToLoki(body)
		case <-selfAsyncLogger.shouldStop:
			// быстрый дренаж очереди без блокировки
			for {
				select {
				case body := <-selfAsyncLogger.lokiCh:
					if body == nil {
						return
					}
					selfAsyncLogger.sendToLoki(body)
				default:
					return
				}
			}
		}
	}
}

// sendToLoki отправляет payload в Loki
func (selfAsyncLogger *AsyncLogger) sendToLoki(body []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "POST", selfAsyncLogger.cfg.LokiEndpoint, bytes.NewReader(body))
	if err != nil {
		// ошибка создания запроса - логируем в stderr, но не блокируем работу
		fmt.Fprintf(os.Stderr, "loki: failed to create request: %v\n", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, errDo := selfAsyncLogger.httpClient.Do(req)
	if errDo != nil {
		// ошибка выполнения запроса - логируем в stderr, но не блокируем работу
		fmt.Fprintf(os.Stderr, "loki: failed to send request: %v\n", errDo)
		return
	}
	// всегда закрываем тело ответа, даже если был не-2xx статус
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
}

/*
@brief Записывает лог-сообщение в stdout и/или файл
Записывает байты сообщения в stdout и/или файл в зависимости от настроек
WriteToConsole и WriteToFile. Автоматически добавляет символ новой строки,
если его нет в конце сообщения.
@param b Байты лог-сообщения для записи
@note Запись выполняется только в те места, для которых включены соответствующие флаги
*/
func (selfAsyncLogger *AsyncLogger) writeBoth(b []byte) {
	if len(b) == 0 {
		return
	}
	if b[len(b)-1] != '\n' {
		b = append(b, '\n')
	}
	// записываем только в те места, для которых включены флаги
	if selfAsyncLogger.cfg.WriteToConsole && selfAsyncLogger.stdoutW != nil {
		_, _ = selfAsyncLogger.stdoutW.Write(b)
	}
	if selfAsyncLogger.cfg.WriteToFile && selfAsyncLogger.fileW != nil {
		_, _ = selfAsyncLogger.fileW.Write(b)
	}
}

/*
@brief Сбрасывает все буферы записи
Выполняет Flush() для всех активных буферов (stdout, файл) и Sync() для файла.
Гарантирует, что все данные записаны на диск или в stdout.
@note Вызывается периодически (раз в секунду) и при завершении работы логгера
*/
func (selfAsyncLogger *AsyncLogger) flush() {
	if selfAsyncLogger.stdoutW != nil {
		_ = selfAsyncLogger.stdoutW.Flush()
	}
	if selfAsyncLogger.fileW != nil {
		_ = selfAsyncLogger.fileW.Flush()
	}
	if selfAsyncLogger.outFile != nil {
		_ = selfAsyncLogger.outFile.Sync()
	}
}

/*
@brief Внутренняя функция для логирования сообщений любого уровня
Выполняет проверку уровня логирования, извлекает метаданные из контекста,
формирует JSON payload и отправляет его в канал для асинхронной записи.
При включённой интеграции с Loki также формирует и отправляет payload в Loki.
@param ctx Контекст, содержащий метаданные (системная информация, идентификаторы, префиксы)
@param level Уровень логирования (1=TRACE, 2=DEBUG, 3=INFO, 4=WARN, 5=ERROR)
@param msg Текст сообщения
@param fields Произвольные поля для обогащения лога
@note Для полей с ключом "error" значения типа error автоматически преобразуются в строку
*/
func (selfAsyncLogger *AsyncLogger) logWithLevel(ctx context.Context, level int, msg string, fields ...domain.Field) {

	if !ShouldLog(level, selfAsyncLogger.minLevel.Load().(int)) {
		return
	}

	sys := domain.GetSystemInfo(ctx)
	req := domain.GetRequestID(ctx)
	curr := domain.GetCurrentID(ctx)

	// сбор префиксов
	prefixObjs := domain.GetPrefixes(ctx)
	prefixes := make([]string, len(prefixObjs))
	for i, p := range prefixObjs {
		prefixes[i] = fmt.Sprintf(p.Format, p.Values...)
	}

	// преобразуем поля в map[string]any
	fieldMap := make(map[string]any, len(fields))
	for _, f := range fields {
		if f.Key == "error" {
			if e, ok := f.Val.(error); ok {
				fieldMap[f.Key] = e.Error()
			} else {
				fieldMap[f.Key] = f.Val
			}
			continue
		}
		fieldMap[f.Key] = f.Val
	}

	// добавляем источник вызова (если AddSource = true)
	if selfAsyncLogger.cfg.AddSource {
		if _, file, line, ok := runtime.Caller(2); ok {
			fieldMap["source"] = fmt.Sprintf("%s:%d", filepath.Base(file), line)
		}
	}

	// формируем JSON-пейлоад без внешних хелперов
	payload := struct {
		TimeStamp string            `json:"timestamp"`
		Level     int               `json:"level"`
		System    domain.SystemInfo `json:"system"`
		CurrentID string            `json:"current_id,omitempty"`
		RequestID string            `json:"request_id,omitempty"`
		Msg       string            `json:"msg"`
		Prefixes  []string          `json:"prefixes,omitempty"`
		Fields    map[string]any    `json:"fields,omitempty"`
	}{
		TimeStamp: domain.Now().UTC().Format("2006-01-02T15:04:05Z"),
		Level:     level,
		System:    sys,
		CurrentID: curr,
		RequestID: req,
		Msg:       msg,
		Prefixes:  prefixes,
		Fields:    fieldMap,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal error: %v\n", err)
		return
	}

	if selfAsyncLogger.cfg.DropWhenFull {
		select {
		case selfAsyncLogger.msgCh <- b:
		case <-selfAsyncLogger.shouldStop:
			return
		default:
			atomic.AddUint64(&selfAsyncLogger.dropped, 1)
		}
	} else {
		select {
		case selfAsyncLogger.msgCh <- b:
		case <-selfAsyncLogger.shouldStop:
			return
		}
	}

	// Если включён Loki — формируем и отправляем в lokiCh (асинхронно).
	// В lokiCh храним данные уже в Loki-ready формате (JSON payload body),
	// чтобы lokiSender мог просто слать.
	if selfAsyncLogger.lokiCh != nil {
		// Формируем payload для Loki одного потока.
		// labels: сервисные метки для фильтрации в Loki (соответствуют меткам в promtail-config.yaml).
		labels := map[string]string{
			"level":   levelToString(level),
			"service": sys.ServiceName,
			"env":     sys.Environment,
			"cluster": sys.ClusterID,
		}

		// Добавляем дополнительные метки, если они присутствуют
		if curr != "" {
			labels["current_id"] = curr
		}
		if req != "" {
			labels["request_id"] = req
		}
		if sys.ComputerId != "" {
			labels["computer_id"] = sys.ComputerId
		}

		// Добавляем все префиксы как один label для мониторинга (если есть)
		// Объединяем все префиксы в одну строку через разделитель " | "
		// Это позволяет фильтровать логи по префиксам без парсинга JSON
		if len(prefixes) > 0 {
			var prefixParts []string
			for _, p := range prefixes {
				if p != "" {
					// Ограничиваем длину каждого префикса для избежания высокой кардинальности
					prefixPart := p
					if len(prefixPart) > 50 {
						prefixPart = prefixPart[:50]
					}
					prefixParts = append(prefixParts, prefixPart)
				}
			}
			if len(prefixParts) > 0 {
				// Объединяем все префиксы в одну строку через " | "
				prefixLabel := strings.Join(prefixParts, " | ")
				// Ограничиваем общую длину label value (Loki рекомендует < 100 символов, но можно больше)
				if len(prefixLabel) > 200 {
					prefixLabel = prefixLabel[:200]
				}
				labels["prefix"] = prefixLabel
			}
		}

		// Добавляем все поля из fields как labels в Loki
		// Все поля автоматически становятся labels для быстрого доступа в Grafana
		labelFields := make(map[string]bool)
		for key := range fieldMap {
			// Пропускаем служебные поля, которые не должны быть labels
			if key != "source" {
				labelFields[key] = true
			}
		}

		// Добавляем поля из fieldMap как labels, если они в списке labelFields
		for key, val := range fieldMap {
			if labelFields[key] {
				// Преобразуем значение в строку для label
				var valStr string
				switch v := val.(type) {
				case string:
					valStr = v
				case int, int8, int16, int32, int64:
					valStr = fmt.Sprintf("%d", v)
				case uint, uint8, uint16, uint32, uint64:
					valStr = fmt.Sprintf("%d", v)
				case float32, float64:
					valStr = fmt.Sprintf("%.0f", v) // Округляем для label
				case bool:
					valStr = fmt.Sprintf("%t", v)
				default:
					// Для других типов преобразуем в строку
					valStr = fmt.Sprintf("%v", v)
				}
				// Ограничиваем длину label value (Loki рекомендует < 100 символов)
				if len(valStr) > 100 {
					valStr = valStr[:100]
				}
				// Добавляем как label только если значение не пустое
				if valStr != "" {
					labels[key] = valStr
				}
			}
		}

		// Не переборщи — большое количество уникальных label values затрудняет Loki.
		// Собираем entry: timestamp + line (используем наш JSON как line)
		entry := struct {
			Streams []struct {
				Stream map[string]string `json:"stream"`
				Values [][2]string       `json:"values"`
			} `json:"streams"`
		}{}

		stream := struct {
			Stream map[string]string `json:"stream"`
			Values [][2]string       `json:"values"`
		}{
			Stream: labels,
			Values: [][2]string{
				{fmt.Sprintf("%d", time.Now().UnixNano()), string(b)}, // копирование данных в строку (~200-500 байт для типичного лога)
			},
		}

		entry.Streams = append(entry.Streams, stream)

		body, merr := json.Marshal(entry)
		if merr == nil {
			if selfAsyncLogger.cfg.DropWhenFull {
				select {
				case selfAsyncLogger.lokiCh <- body:
				case <-selfAsyncLogger.shouldStop:
					return
				default:
					// не блокируем; дропаем при переполнении
				}
			} else {
				select {
				case selfAsyncLogger.lokiCh <- body:
				case <-selfAsyncLogger.shouldStop:
					return
				}
			}
		}
	}
}

/*
@brief Логирует сообщение уровня TRACE
Используется для наиболее детального логирования, трассировки выполнения программы.
@param ctx Контекст, содержащий метаданные
@param msg Текст сообщения
@param fields Произвольные поля для обогащения лога
*/
func (selfAsyncLogger *AsyncLogger) Trace(ctx context.Context, msg string, fields ...domain.Field) {
	selfAsyncLogger.logWithLevel(ctx, levelTrace, msg, fields...)
}

/*
@brief Логирует сообщение уровня DEBUG
Используется для отладочной информации, диагностики проблем.
@param ctx Контекст, содержащий метаданные
@param msg Текст сообщения
@param fields Произвольные поля для обогащения лога
*/
func (selfAsyncLogger *AsyncLogger) Debug(ctx context.Context, msg string, fields ...domain.Field) {
	selfAsyncLogger.logWithLevel(ctx, levelDebug, msg, fields...)
}

/*
@brief Логирует сообщение уровня INFO
Используется для логирования нормального хода выполнения программы, важных событий и состояний системы.
@param ctx Контекст, содержащий метаданные
@param msg Текст сообщения
@param fields Произвольные поля для обогащения лога
*/
func (selfAsyncLogger *AsyncLogger) Info(ctx context.Context, msg string, fields ...domain.Field) {
	selfAsyncLogger.logWithLevel(ctx, levelInfo, msg, fields...)
}

/*
@brief Логирует сообщение уровня WARN
Используется для логирования потенциально проблемных ситуаций, которые не являются критическими ошибками.
@param ctx Контекст, содержащий метаданные
@param msg Текст сообщения
@param fields Произвольные поля для обогащения лога
*/
func (selfAsyncLogger *AsyncLogger) Warn(ctx context.Context, msg string, fields ...domain.Field) {
	selfAsyncLogger.logWithLevel(ctx, levelWarn, msg, fields...)
}

/*
@brief Логирует сообщение уровня ERROR
Используется для логирования ошибок, которые требуют немедленного внимания и могут влиять на работу системы.
@param ctx Контекст, содержащий метаданные
@param msg Текст сообщения
@param fields Произвольные поля для обогащения лога
*/
func (selfAsyncLogger *AsyncLogger) Error(ctx context.Context, msg string, fields ...domain.Field) {
	selfAsyncLogger.logWithLevel(ctx, levelError, msg, fields...)
}

/*
@brief Безопасно завершает работу логгера
Выполняет корректное завершение работы логгера: сигнализирует фоновым горутинам
о необходимости остановки, дожидается обработки всех сообщений из очереди,
сбрасывает буферы и закрывает файлы. Гарантирует, что все логи будут записаны
перед завершением.
@return error ErrClosed, если логгер уже был закрыт, nil в случае успеха
@warning Всегда вызывайте Sync() при завершении работы приложения (например, через defer) для гарантии записи всех логов
@note Повторный вызов Sync() вернёт ErrClosed. Метод безопасен для многократного вызова благодаря sync.Once
*/
func (selfAsyncLogger *AsyncLogger) Sync() error {
	executed := false
	selfAsyncLogger.closeOnce.Do(func() {
		executed = true
		// сигнализируем остановку фон-процессам
		close(selfAsyncLogger.shouldStop)
		// msgCh не закрываем, чтобы избежать гонки send-on-closed;
		// writer завершится по shouldStop и сам дренирует очередь
		selfAsyncLogger.wg.Wait()
		selfAsyncLogger.flush()
		if selfAsyncLogger.outFile != nil {
			_ = selfAsyncLogger.outFile.Close()
		}
	})
	if !executed {
		return ErrClosed
	}
	return nil
}

/*
@brief Динамически изменяет минимальный уровень логирования
Позволяет изменять уровень логирования во время выполнения программы без перезапуска.
Полезно для временного включения детального логирования при диагностике проблем.
@param level Новый минимальный уровень (1=TRACE, 2=DEBUG, 3=INFO, 4=WARN, 5=ERROR)
@note Неизвестные уровни будут использоваться как есть (сравнение происходит численно)
*/
func (selfAsyncLogger *AsyncLogger) SetLevel(level int) {
	selfAsyncLogger.minLevel.Store(level)
}

/*
@brief Возвращает количество дропнутых сообщений
Возвращает количество сообщений, которые были отброшены при переполнении очереди.
Актуально только при DropWhenFull=true в конфигурации.
@return uint64 Количество дропнутых сообщений с момента создания логгера
@note Используйте эту метрику для мониторинга перегрузки системы логирования. Регулярно проверяйте значение и отправляйте алерты при превышении порога
*/
func (selfAsyncLogger *AsyncLogger) GetDropped() uint64 {
	return atomic.LoadUint64(&selfAsyncLogger.dropped)
}

const (
	levelTrace = 1
	levelDebug = 2
	levelInfo  = 3
	levelWarn  = 4
	levelError = 5
)

/*
@brief Преобразует числовой уровень логирования в строковое представление
Используется для формирования меток в Loki и других случаях, когда требуется строковое представление уровня.
@param level Числовой уровень логирования (1=TRACE, 2=DEBUG, 3=INFO, 4=WARN, 5=ERROR)
@return string Строковое представление уровня или "UNKNOWN" для неизвестных значений
*/
func levelToString(level int) string {
	switch level {
	case levelTrace:
		return "TRACE"
	case levelDebug:
		return "DEBUG"
	case levelInfo:
		return "INFO"
	case levelWarn:
		return "WARN"
	case levelError:
		return "ERROR"
	default:
		return "UNKNOWN"
	}
}

/*
@brief Проверяет, нужно ли логировать сообщение заданного уровня
Сравнивает уровень сообщения с минимальным уровнем логирования и возвращает true,
если сообщение должно быть залогировано. Полезно для предварительной проверки
перед формированием дорогостоящих данных для логирования.
@param level Уровень логируемого сообщения (1=TRACE, 2=DEBUG, 3=INFO, 4=WARN, 5=ERROR)
@param min Минимальный уровень логирования, установленный в конфигурации
@return bool true, если сообщение должно быть залогировано, false в противном случае
@note Используйте эту функцию для оптимизации производительности перед формированием сложных структур данных для логирования
*/
func ShouldLog(level, min int) bool {
	return level >= min
}
