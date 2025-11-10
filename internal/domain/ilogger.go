package domain

import (
	"context"
	"time"
)

/*
@brief Обёртка для получения текущего времени
Используется для подмены времени в тестах. По умолчанию возвращает результат time.Now(), но может быть переопределена для фиксации времени в тестовых сценариях.
@return time.Time Текущее время
@note Для тестирования можно переопределить эту переменную на функцию, возвращающую фиксированное время
*/
var Now = func() time.Time { return time.Now() }

/*
@brief Интерфейс логгера
Определяет контракт для всех реализаций логгера. Позволяет легко подменять реализацию в тестах или использовать различные варианты логирования без изменения кода приложения.
Все методы логирования принимают контекст, который может содержать системную информацию, идентификаторы запросов и префиксы, добавляемые через утилитные функции WithSystemInfo, WithRequestID и т.д.
*/
type ILogger interface {
	Trace(ctx context.Context, msg string, fields ...Field)
	Debug(ctx context.Context, msg string, fields ...Field)
	Info(ctx context.Context, msg string, fields ...Field)
	Warn(ctx context.Context, msg string, fields ...Field)
	Error(ctx context.Context, msg string, fields ...Field)
	SetLevel(level int)
	GetDropped() uint64
	Sync() error
}

// ===== Контекстные утилиты =====

type ctxKey string

const (
	systemInfoKey ctxKey = "logger_system_info"
	currentIDKey  ctxKey = "logger_current_id"
	requestIDKey  ctxKey = "logger_request_id"
)

/*
@brief Ключ для хранения префиксов в контексте
Используется для хранения массива префиксов в контексте.
Префиксы могут быть вложенными, поэтому хранятся как массив.
*/
type prefixKey struct{}

/*
@brief Добавляет системную информацию в контекст
Встраивает SystemInfo в контекст для последующего использования при формировании лог-сообщений. Все логи, созданные в этом контексте, будут содержать указанную системную информацию.
@param ctx Контекст для обогащения
@param info Системная информация (компьютер, кластер, сервис, окружение)
@return context.Context Новый контекст с добавленной системной информацией
@note Системная информация обычно устанавливается один раз при инициализации приложения и передаётся через весь жизненный цикл запроса
*/
func WithSystemInfo(ctx context.Context, info SystemInfo) context.Context {
	return context.WithValue(ctx, systemInfoKey, info)
}

/*
@brief Извлекает системную информацию из контекста
Возвращает SystemInfo, ранее добавленную в контекст через WithSystemInfo.
Если системная информация отсутствует, возвращает пустую структуру.
@param ctx Контекст для извлечения данных
@return SystemInfo Системная информация из контекста или пустая структура
*/
func GetSystemInfo(ctx context.Context) SystemInfo {
	if v, ok := ctx.Value(systemInfoKey).(SystemInfo); ok {
		return v
	}
	return SystemInfo{}
}

/*
@brief Добавляет идентификатор текущего воркера в контекст
Используется для логирования идентификатора текущего обрабатываемого
элемента (например, ID воркера, задачи или потока). Полезно для
трассировки обработки конкретных элементов в параллельных системах.
@param ctx Контекст для обогащения
@param id Идентификатор текущего элемента
@return context.Context Новый контекст с добавленным идентификатором
*/
func WithCurrentID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, currentIDKey, id)
}

/*
@brief Добавляет идентификатор запроса в контекст
Используется для трассировки запросов через систему. Все логи,
созданные в контексте с request ID, будут содержать этот идентификатор,
что позволяет отслеживать весь путь запроса через различные компоненты.
@param ctx Контекст для обогащения
@param id Идентификатор запроса (обычно генерируется при входе запроса в систему)
@return context.Context Новый контекст с добавленным идентификатором запроса
@note Request ID обычно устанавливается в middleware при входе HTTP-запроса и передаётся через все слои приложения
*/
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey, id)
}

/*
@brief Извлекает идентификатор текущего воркера из контекста
Возвращает идентификатор, ранее добавленный через WithCurrentID.
Если идентификатор отсутствует, возвращает пустую строку.
@param ctx Контекст для извлечения данных
@return string Идентификатор текущего воркера или пустая строка
*/
func GetCurrentID(ctx context.Context) string { return getString(ctx, currentIDKey) }

/*
@brief Извлекает идентификатор запроса из контекста
Возвращает идентификатор запроса, ранее добавленный через WithRequestID.
Если идентификатор отсутствует, возвращает пустую строку.
@param ctx Контекст для извлечения данных
@return string Идентификатор запроса или пустая строка
*/
func GetRequestID(ctx context.Context) string { return getString(ctx, requestIDKey) }

/*
@brief Добавляет префикс к лог-сообщениям в контексте
Позволяет добавлять форматированные префиксы к сообщениям для
группировки и категоризации логов. Префиксы могут быть вложенными -
каждый вызов добавляет новый префикс к существующим.
@param ctx Контекст для обогащения
@param format Строка формата (как в fmt.Sprintf), например "[handler-%s]"
@param values Значения для подстановки в формат
@return context.Context Новый контекст с добавленным префиксом
@note Префиксы накапливаются - каждый вызов добавляет новый префикс к существующим. При формировании лога все префиксы объединяются в массив строк в порядке добавления
*/
func WithLogPrefix(ctx context.Context, format string, values ...any) context.Context {
	p := Prefix{Format: format, Values: values}
	existing := ctx.Value(prefixKey{})
	if existing == nil {
		return context.WithValue(ctx, prefixKey{}, []Prefix{p})
	}
	return context.WithValue(ctx, prefixKey{}, append(existing.([]Prefix), p))
}

/*
@brief Извлекает все префиксы из контекста
Возвращает массив всех префиксов, добавленных в контекст через WithLogPrefix.
Префиксы возвращаются в порядке добавления.
@param ctx Контекст для извлечения данных
@return []Prefix Массив префиксов или nil, если префиксы отсутствуют
*/
func GetPrefixes(ctx context.Context) []Prefix {
	existing := ctx.Value(prefixKey{})
	if existing == nil {
		return nil
	}
	if p, ok := existing.([]Prefix); ok {
		return p
	}
	return nil
}

/*
@brief Вспомогательная функция для извлечения строки из контекста
Извлекает строковое значение по заданному ключу из контекста.
Используется внутренне для получения идентификаторов из контекста.
@param ctx Контекст для извлечения данных
@param key Ключ для поиска значения в контексте
@return string Строковое значение или пустая строка, если значение отсутствует или имеет неверный тип
*/
func getString(ctx context.Context, key any) string {
	if v := ctx.Value(key); v != nil {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}
