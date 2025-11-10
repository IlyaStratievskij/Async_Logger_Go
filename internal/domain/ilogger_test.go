package domain

import (
	"context"
	"testing"
	"time"
)

type dummyLogger struct{}

func (d *dummyLogger) Trace(ctx context.Context, msg string, fields ...Field) {}
func (d *dummyLogger) Debug(ctx context.Context, msg string, fields ...Field) {}
func (d *dummyLogger) Info(ctx context.Context, msg string, fields ...Field)  {}
func (d *dummyLogger) Warn(ctx context.Context, msg string, fields ...Field)  {}
func (d *dummyLogger) Error(ctx context.Context, msg string, fields ...Field) {}
func (d *dummyLogger) SetLevel(level int)                                  {}
func (d *dummyLogger) GetDropped() uint64                                     { return 0 }
func (d *dummyLogger) Sync() error                                            { return nil }

func TestNowWrapper(t *testing.T) {
	// подменим Now на фиктивный
	old := Now
	defer func() { Now = old }()

	expected := time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC)
	Now = func() time.Time { return expected }

	got := Now()
	if !got.Equal(expected) {
		t.Errorf("Now() = %v, want %v", got, expected)
	}
}

func TestWithSystemInfoAndGetSystemInfo(t *testing.T) {
	ctx := context.Background()
	info := SystemInfo{ComputerId: "123", ServiceName: "svc"}
	ctx = WithSystemInfo(ctx, info)

	got := GetSystemInfo(ctx)
	if got.ComputerId != "123" || got.ServiceName != "svc" {
		t.Errorf("GetSystemInfo returned %+v, want %+v", got, info)
	}

	// без данных должен вернуть пустую структуру
	empty := GetSystemInfo(context.Background())
	if empty.ServiceName != "" {
		t.Errorf("expected empty SystemInfo, got %+v", empty)
	}
}

func TestWithCurrentAndRequestID(t *testing.T) {
	ctx := context.Background()
	ctx = WithCurrentID(ctx, "cur1")
	ctx = WithRequestID(ctx, "req2")

	if got := GetCurrentID(ctx); got != "cur1" {
		t.Errorf("GetCurrentID = %q, want cur1", got)
	}
	if got := GetRequestID(ctx); got != "req2" {
		t.Errorf("GetRequestID = %q, want req2", got)
	}

	// проверим getString на несуществующем ключе
	if s := getString(context.Background(), "unknown"); s != "" {
		t.Errorf("expected empty string, got %q", s)
	}
}

func TestWithLogPrefixAndGetPrefixes(t *testing.T) {
	ctx := context.Background()
	ctx = WithLogPrefix(ctx, "[task-%d]", 5)
	ctx = WithLogPrefix(ctx, "[sub-%s]", "A")

	prefixes := GetPrefixes(ctx)
	if len(prefixes) != 2 {
		t.Fatalf("expected 2 prefixes, got %d", len(prefixes))
	}
	if prefixes[0].Format != "[task-%d]" || prefixes[1].Format != "[sub-%s]" {
		t.Errorf("unexpected prefix values: %+v", prefixes)
	}

	// при отсутствии — nil
	if ps := GetPrefixes(context.Background()); ps != nil {
		t.Errorf("expected nil prefixes, got %+v", ps)
	}
}

func TestILoggerInterfaceSatisfaction(t *testing.T) {
	// Проверка, что dummyLogger реализует интерфейс ILogger
	var _ ILogger = (*dummyLogger)(nil)
}
