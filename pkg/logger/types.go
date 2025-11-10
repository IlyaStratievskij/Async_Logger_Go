package logger

import (
	"logger/internal/domain"
	"logger/internal/worker"
)

// Псевдонимы типов и реэкспорт утилит контекста — публичный API
type (
	Field      = domain.Field
	Config     = domain.Config
	SystemInfo = domain.SystemInfo
	ILogger    = domain.ILogger
)

var (
	WithSystemInfo = domain.WithSystemInfo
	WithCurrentID  = domain.WithCurrentID
	WithRequestID  = domain.WithRequestID
	WithLogPrefix  = domain.WithLogPrefix
)

const (
	Trace int = 1
	Debug int = 2
	Info  int = 3
	Warn  int = 4
	Error int = 5
)

/*
@brief Проверяет, нужно ли логировать сообщение заданного уровня
Сравнивает уровень сообщения с минимальным уровнем логирования и возвращает true, если сообщение должно быть залогировано. Полезно для предварительной проверки перед формированием дорогостоящих данных для логирования.
@param level Уровень логируемого сообщения (1=TRACE, 2=DEBUG, 3=INFO, 4=WARN, 5=ERROR)
@param min Минимальный уровень логирования, установленный в конфигурации
@return bool true, если сообщение должно быть залогировано, false в противном случае
@note Используйте эту функцию для оптимизации производительности перед формированием сложных структур данных для логирования
*/
var ShouldLog = worker.ShouldLog
