package logger

import (
	"context"
	"testing"
	"time"
)

// mockLogger реализует интерфейс ILogger для проверки вызовов
type mockLogger struct {
	lastMsg string
}

func (m *mockLogger) Trace(ctx context.Context, msg string, fields ...Field) { m.lastMsg = msg }
func (m *mockLogger) Debug(ctx context.Context, msg string, fields ...Field) { m.lastMsg = msg }
func (m *mockLogger) Info(ctx context.Context, msg string, fields ...Field)  { m.lastMsg = msg }
func (m *mockLogger) Warn(ctx context.Context, msg string, fields ...Field)  { m.lastMsg = msg }
func (m *mockLogger) Error(ctx context.Context, msg string, fields ...Field) { m.lastMsg = msg }
func (m *mockLogger) SetLevel(level int)                                  {}
func (m *mockLogger) GetDropped() uint64                                     { return 0 }
func (m *mockLogger) Sync() error                                            { return nil }

func TestNewLogger(t *testing.T) {
	cfg := Config{}
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("New() returned error: %v", err)
	}
	if l == nil {
		t.Fatal("New() returned nil logger")
	}
}

func TestNowProxy(t *testing.T) {
	old := Now
	defer func() { Now = old }()

	expected := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	Now = func() time.Time { return expected }

	got := Now()
	if !got.Equal(expected) {
		t.Errorf("Now proxy = %v, want %v", got, expected)
	}
}

func TestShouldLogProxy(t *testing.T) {
	if ShouldLog(Debug, Info) {
		t.Errorf("ShouldLog(Debug, Info) = true, want false")
	}
	if !ShouldLog(Warn, Trace) {
		t.Errorf("ShouldLog(Warn, Trace) = false, want true")
	}
}

func TestLogLevelConstants(t *testing.T) {
	want := []int{1, 2, 3, 4, 5} // TRACE, DEBUG, INFO, WARN, ERROR
	got := []int{Trace, Debug, Info, Warn, Error}

	for i := range want {
		if got[i] != want[i] {
			t.Errorf("constant %d = %d, want %d", i, got[i], want[i])
		}
	}
}

func TestTypeAliasesCompile(t *testing.T) {
	// Проверим, что алиасы доступны и корректны
	var f Field
	f.Key = "key"
	f.Val = "val"

	var cfg Config
	cfg.MinLevel = 2 // DEBUG

	var sys SystemInfo
	sys.ServiceName = "core"

	var _ ILogger = (*mockLogger)(nil) // интерфейсная проверка

	// просто чтобы компилятор не ругался
	_ = f
	_ = cfg
	_ = sys
}
