package worker

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"logger/internal/domain"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewAsyncLogger_Defaults(t *testing.T) {
	cfg := domain.Config{
		WriteToFile:    false,
		WriteToConsole: false,
	}

	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	if l.cfg.BufferSize != 1024 {
		t.Errorf("default BufferSize = %d, want 1024", l.cfg.BufferSize)
	}
	if l.cfg.MinLevel != 3 {
		t.Errorf("default MinLevel = %d, want 3 (INFO)", l.cfg.MinLevel)
	}
	if l.msgCh == nil {
		t.Error("msgCh not initialized")
	}
	if l.shouldStop == nil {
		t.Error("shouldStop not initialized")
	}
}

func TestDirOf(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"a/b/c.log", "a/b"},
		{`a\b\c.log`, `a\b`},
		{"file.log", "."},
	}
	for _, tt := range tests {
		if got := dirOf(tt.in); got != tt.want {
			t.Errorf("dirOf(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestLokiSenderMock(t *testing.T) {
	// мок HTTP-клиента
	var called int32
	server := http.Server{}
	defer server.Close()

	cfg := domain.Config{
		LokiEndpoint: "http://localhost:9999",
	}
	l, _ := NewAsyncLogger(cfg)

	l.httpClient = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			atomic.AddInt32(&called, 1)
			resp := &http.Response{
				StatusCode: 200,
				Body:       io.NopCloser(strings.NewReader("ok")),
			}
			return resp, nil
		}),
	}

	ctx := context.Background()
	l.Info(ctx, "loki test")
	time.Sleep(200 * time.Millisecond)
	l.Sync()

	if atomic.LoadInt32(&called) == 0 {
		t.Error("expected Loki sender to make at least one HTTP request")
	}
}

type roundTripperFunc func(req *http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestLogWithLevelInfo_JSONPayload(t *testing.T) {
	cfg := domain.Config{
		WriteToConsole: false,
		WriteToFile:    false,
	}
	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	// перехватываем вывод - подменим writer
	var buf bytes.Buffer
	l.stdoutW = bufio.NewWriter(&buf)
	l.cfg.WriteToConsole = true

	oldNow := domain.Now
	domain.Now = func() time.Time {
		return time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	}
	defer func() { domain.Now = oldNow }()

	ctx := context.Background()
	ctx = domain.WithSystemInfo(ctx, domain.SystemInfo{
		ServiceName: "svc", Environment: "dev",
	})
	ctx = domain.WithRequestID(ctx, "req123")
	ctx = domain.WithCurrentID(ctx, "cur789")
	ctx = domain.WithLogPrefix(ctx, "[job-%d]", 7)

	l.Info(ctx, "test message", domain.Field{Key: "x", Val: 1}, domain.Field{Key: "error", Val: io.EOF})

	// ждём пока write сбросит
	time.Sleep(100 * time.Millisecond)
	l.flush()

	output := buf.String()
	if !strings.Contains(output, `"msg":"test message"`) {
		t.Errorf("missing message in output: %s", output)
	}
	if !strings.Contains(output, `"x":1`) {
		t.Errorf("missing field 'x': %s", output)
	}
	if !strings.Contains(output, `"error":"EOF"`) {
		t.Errorf("missing field 'error': %s", output)
	}
	if !strings.Contains(output, `"request_id":"req123"`) {
		t.Errorf("missing request_id: %s", output)
	}
	if !strings.Contains(output, `"current_id":"cur789"`) {
		t.Errorf("missing current_id: %s", output)
	}
	if !strings.Contains(output, `"svc"`) || !strings.Contains(output, `"dev"`) {
		t.Errorf("missing system info: %s", output)
	}
	if !strings.Contains(output, "[job-7]") {
		t.Errorf("missing prefix: %s", output)
	}
}

func TestSyncTwice(t *testing.T) {
	cfg := domain.Config{}
	l, _ := NewAsyncLogger(cfg)
	if err := l.Sync(); err != nil {
		t.Fatalf("unexpected error on first sync: %v", err)
	}
	if err := l.Sync(); err != ErrClosed {
		t.Errorf("expected ErrClosed on second sync, got %v", err)
	}
}

func TestSetLevelAndShouldLog(t *testing.T) {
	cfg := domain.Config{}
	l, _ := NewAsyncLogger(cfg)
	defer l.Sync()

	l.SetLevel(5) // ERROR

	if ShouldLog(3, 5) { // INFO, ERROR
		t.Error("INFO should not log when min=ERROR")
	}
}

func TestGetDropped_DropWhenFull(t *testing.T) {
	cfg := domain.Config{
		BufferSize:   1,
		DropWhenFull: true,
	}
	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	ctx := context.Background()
	for i := 0; i < 10; i++ {
		l.Info(ctx, "drop test", domain.Field{Key: "n", Val: i})
	}
	time.Sleep(100 * time.Millisecond)

	dropped := l.GetDropped()
	if dropped == 0 {
		t.Errorf("expected some dropped messages, got %d", dropped)
	}
}

func TestShouldLog(t *testing.T) {
	cases := []struct {
		level int
		min   int
		want  bool
	}{
		{1, 1, true},  // TRACE, TRACE
		{2, 1, true},  // DEBUG, TRACE
		{3, 2, true},  // INFO, DEBUG
		{4, 3, true},  // WARN, INFO
		{5, 4, true},  // ERROR, WARN
		{2, 3, false}, // DEBUG, INFO
		{1, 2, false}, // TRACE, DEBUG
		{3, 0, true},  // INFO, 0 (default)
		{2, 0, true},  // DEBUG, 0 (default)
	}

	for _, c := range cases {
		if got := ShouldLog(c.level, c.min); got != c.want {
			t.Errorf("ShouldLog(%d, %d) = %v, want %v", c.level, c.min, got, c.want)
		}
	}
}

func TestNewAsyncLogger_WithCustomFilePath(t *testing.T) {
	// Тест для случая, когда FilePath и ServerName заданы
	cfg := domain.Config{
		FilePath:       "test_logs",
		ServerName:     "myservice",
		WriteToFile:    false,
		WriteToConsole: false,
	}

	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	// Проверяем, что путь был обработан правильно: test_logs/myservice_TIMESTAMP_PID.log
	if !strings.Contains(l.cfg.FilePath, "test_logs") {
		t.Errorf("FilePath should contain 'test_logs', got %q", l.cfg.FilePath)
	}
	if !strings.Contains(l.cfg.FilePath, "myservice") {
		t.Errorf("FilePath should contain 'myservice', got %q", l.cfg.FilePath)
	}
	if !strings.HasSuffix(l.cfg.FilePath, ".log") {
		t.Errorf("FilePath should end with .log, got %q", l.cfg.FilePath)
	}
	// Проверяем формат: должно быть myservice_TIMESTAMP_PID.log
	if !strings.Contains(l.cfg.FilePath, "_") {
		t.Errorf("FilePath should contain timestamp and PID, got %q", l.cfg.FilePath)
	}
}

func TestNewAsyncLogger_WithDefaultServerName(t *testing.T) {
	// Тест для случая, когда ServerName не задан (должен использоваться "app")
	cfg := domain.Config{
		FilePath:       "test_logs",
		WriteToFile:    false,
		WriteToConsole: false,
	}

	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	// Проверяем, что путь был обработан правильно: test_logs/app_TIMESTAMP_PID.log
	if !strings.Contains(l.cfg.FilePath, "test_logs") {
		t.Errorf("FilePath should contain 'test_logs', got %q", l.cfg.FilePath)
	}
	if !strings.Contains(l.cfg.FilePath, "app") {
		t.Errorf("FilePath should contain 'app' (default ServerName), got %q", l.cfg.FilePath)
	}
	if !strings.HasSuffix(l.cfg.FilePath, ".log") {
		t.Errorf("FilePath should end with .log, got %q", l.cfg.FilePath)
	}
}

func TestNewAsyncLogger_WriteToFile(t *testing.T) {
	// Тест для создания файла и директории
	tmpDir := t.TempDir()
	logDir := tmpDir + "/subdir"

	cfg := domain.Config{
		FilePath:    logDir,
		ServerName:  "mylog",
		WriteToFile: true,
	}

	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	// Проверяем, что файл был создан
	if l.outFile == nil {
		t.Fatal("outFile should be initialized when WriteToFile is true")
	}

	// Проверяем, что файл действительно существует
	actualPath := l.cfg.FilePath
	if _, err := os.Stat(actualPath); os.IsNotExist(err) {
		t.Errorf("log file should exist at %q", actualPath)
	}

	// Проверяем, что можно записать в файл
	ctx := context.Background()
	l.Info(ctx, "test message")
	time.Sleep(100 * time.Millisecond)
	l.flush()

	// Проверяем содержимое файла
	content, err := os.ReadFile(actualPath)
	if err != nil {
		t.Fatalf("failed to read log file: %v", err)
	}
	if !strings.Contains(string(content), "test message") {
		t.Errorf("log file should contain 'test message', got: %s", string(content))
	}
}

func TestNewAsyncLogger_BuffersInitialization(t *testing.T) {
	// Тест для инициализации буферов stdoutW и fileW
	tmpDir := t.TempDir()
	logDir := tmpDir

	t.Run("WriteToConsole only", func(t *testing.T) {
		cfg := domain.Config{
			WriteToConsole: true,
			WriteToFile:    false,
		}
		l, err := NewAsyncLogger(cfg)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		defer l.Sync()

		if l.stdoutW == nil {
			t.Error("stdoutW should be initialized when WriteToConsole is true")
		}
		if l.fileW != nil {
			t.Error("fileW should be nil when WriteToFile is false")
		}
	})

	t.Run("WriteToFile only", func(t *testing.T) {
		cfg := domain.Config{
			FilePath:       logDir,
			ServerName:      "test",
			WriteToConsole: false,
			WriteToFile:    true,
		}
		l, err := NewAsyncLogger(cfg)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		defer l.Sync()

		if l.stdoutW != nil {
			t.Error("stdoutW should be nil when WriteToConsole is false")
		}
		if l.fileW == nil {
			t.Error("fileW should be initialized when WriteToFile is true")
		}
		if l.outFile == nil {
			t.Error("outFile should be initialized when WriteToFile is true")
		}
	})

	t.Run("Both WriteToConsole and WriteToFile", func(t *testing.T) {
		cfg := domain.Config{
			FilePath:       logDir,
			ServerName:     "test",
			WriteToConsole: true,
			WriteToFile:    true,
		}
		l, err := NewAsyncLogger(cfg)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		defer l.Sync()

		if l.stdoutW == nil {
			t.Error("stdoutW should be initialized when WriteToConsole is true")
		}
		if l.fileW == nil {
			t.Error("fileW should be initialized when WriteToFile is true")
		}
		if l.outFile == nil {
			t.Error("outFile should be initialized when WriteToFile is true")
		}
	})

	t.Run("Neither WriteToConsole nor WriteToFile", func(t *testing.T) {
		cfg := domain.Config{
			WriteToConsole: false,
			WriteToFile:    false,
		}
		l, err := NewAsyncLogger(cfg)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		defer l.Sync()

		if l.stdoutW != nil {
			t.Error("stdoutW should be nil when WriteToConsole is false")
		}
		if l.fileW != nil {
			t.Error("fileW should be nil when WriteToFile is false")
		}
		if l.outFile != nil {
			t.Error("outFile should be nil when WriteToFile is false")
		}
	})
}

func TestTrace(t *testing.T) {
	cfg := domain.Config{
		WriteToConsole: false,
		WriteToFile:    false,
		MinLevel:       1, // TRACE
	}
	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	var buf bytes.Buffer
	l.stdoutW = bufio.NewWriter(&buf)
	l.cfg.WriteToConsole = true

	ctx := context.Background()
	l.Trace(ctx, "trace message", domain.Field{Key: "key", Val: "value"})

	time.Sleep(100 * time.Millisecond)
	l.flush()

	output := buf.String()
	if !strings.Contains(output, `"level":1`) {
		t.Errorf("missing TRACE level (1) in output: %s", output)
	}
	if !strings.Contains(output, `"msg":"trace message"`) {
		t.Errorf("missing message in output: %s", output)
	}
	if !strings.Contains(output, `"key":"value"`) {
		t.Errorf("missing field in output: %s", output)
	}
}

func TestDebug(t *testing.T) {
	cfg := domain.Config{
		WriteToConsole: false,
		WriteToFile:    false,
		MinLevel:       2, // DEBUG
	}
	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	var buf bytes.Buffer
	l.stdoutW = bufio.NewWriter(&buf)
	l.cfg.WriteToConsole = true

	ctx := context.Background()
	l.Debug(ctx, "debug message", domain.Field{Key: "debug_key", Val: 42})

	time.Sleep(100 * time.Millisecond)
	l.flush()

	output := buf.String()
	if !strings.Contains(output, `"level":2`) {
		t.Errorf("missing DEBUG level (2) in output: %s", output)
	}
	if !strings.Contains(output, `"msg":"debug message"`) {
		t.Errorf("missing message in output: %s", output)
	}
	if !strings.Contains(output, `"debug_key":42`) {
		t.Errorf("missing field in output: %s", output)
	}
}

func TestWarn(t *testing.T) {
	cfg := domain.Config{
		WriteToConsole: false,
		WriteToFile:    false,
		MinLevel:       4, // WARN
	}
	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	var buf bytes.Buffer
	l.stdoutW = bufio.NewWriter(&buf)
	l.cfg.WriteToConsole = true

	ctx := context.Background()
	l.Warn(ctx, "warn message", domain.Field{Key: "warning", Val: true})

	time.Sleep(100 * time.Millisecond)
	l.flush()

	output := buf.String()
	if !strings.Contains(output, `"level":4`) {
		t.Errorf("missing WARN level (4) in output: %s", output)
	}
	if !strings.Contains(output, `"msg":"warn message"`) {
		t.Errorf("missing message in output: %s", output)
	}
	if !strings.Contains(output, `"warning":true`) {
		t.Errorf("missing field in output: %s", output)
	}
}

func TestError(t *testing.T) {
	cfg := domain.Config{
		WriteToConsole: false,
		WriteToFile:    false,
		MinLevel:       5, // ERROR
	}
	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	var buf bytes.Buffer
	l.stdoutW = bufio.NewWriter(&buf)
	l.cfg.WriteToConsole = true

	ctx := context.Background()
	testErr := errors.New("test error")
	l.Error(ctx, "error message", domain.Field{Key: "error", Val: testErr})

	time.Sleep(100 * time.Millisecond)
	l.flush()

	output := buf.String()
	if !strings.Contains(output, `"level":5`) {
		t.Errorf("missing ERROR level (5) in output: %s", output)
	}
	if !strings.Contains(output, `"msg":"error message"`) {
		t.Errorf("missing message in output: %s", output)
	}
	if !strings.Contains(output, `"error":"test error"`) {
		t.Errorf("missing error field in output: %s", output)
	}
}

func TestAllLogLevels(t *testing.T) {
	// Комплексный тест для всех уровней логирования
	cfg := domain.Config{
		WriteToConsole: false,
		WriteToFile:    false,
		MinLevel:       1, // TRACE
	}
	l, err := NewAsyncLogger(cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer l.Sync()

	var buf bytes.Buffer
	l.stdoutW = bufio.NewWriter(&buf)
	l.cfg.WriteToConsole = true

	ctx := context.Background()

	// Вызываем все методы логирования
	l.Trace(ctx, "trace msg")
	l.Debug(ctx, "debug msg")
	l.Info(ctx, "info msg")
	l.Warn(ctx, "warn msg")
	l.Error(ctx, "error msg")

	time.Sleep(200 * time.Millisecond)
	l.flush()

	output := buf.String()

	// Проверяем, что все уровни присутствуют в выводе
	levels := []int{1, 2, 3, 4, 5} // TRACE, DEBUG, INFO, WARN, ERROR
	for _, level := range levels {
		if !strings.Contains(output, fmt.Sprintf(`"level":%d`, level)) {
			t.Errorf("missing level %d in output", level)
		}
	}

	// Проверяем, что все сообщения присутствуют
	messages := []string{"trace msg", "debug msg", "info msg", "warn msg", "error msg"}
	for _, msg := range messages {
		if !strings.Contains(output, msg) {
			t.Errorf("missing message '%s' in output", msg)
		}
	}
}
