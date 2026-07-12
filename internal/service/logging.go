package service

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"dht-server/internal/dht"

	"github.com/natefinch/lumberjack"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

const (
	defaultLogFileMaxSizeMB  = 100
	defaultLogFileMaxBackups = 10
	defaultLogFileMaxAgeDays = 30
)

type LogOptions struct {
	Verbosity string
	Types     string
	JSON      bool
	FilePath  string
	File      LogFileOptions
}

type LogFileOptions struct {
	MaxSizeMB  int
	MaxBackups int
	MaxAgeDays int
	Compress   bool
}

func DefaultLogFileOptions() LogFileOptions {
	return LogFileOptions{
		MaxSizeMB:  defaultLogFileMaxSizeMB,
		MaxBackups: defaultLogFileMaxBackups,
		MaxAgeDays: defaultLogFileMaxAgeDays,
	}
}

func SetupLogger(opts LogOptions) (*lumberjack.Logger, error) {
	level, err := parseLogLevel(opts.Verbosity)
	if err != nil {
		return nil, err
	}

	overrides, err := parseLogLevelOverrides(opts.Types)
	if err != nil {
		return nil, err
	}

	out, logFile, err := newLogOutput(os.Stderr, opts.FilePath, opts.File)
	if err != nil {
		return nil, err
	}

	writer := logWriter(out, opts.JSON)
	baseLevel := level
	for _, override := range overrides {
		if override < baseLevel {
			baseLevel = override
		}
	}
	if len(overrides) > 0 {
		writer = levelOverrideWriter{
			writer:    writer,
			level:     level,
			overrides: overrides,
		}
	}

	zerolog.TimeFieldFormat = time.RFC3339
	zerolog.SetGlobalLevel(zerolog.TraceLevel)
	base := zerolog.New(writer).Level(baseLevel).With().Timestamp().Logger()
	log.Logger = base.With().Str("component", "server").Logger()

	dhtLog := base.With().Str("component", "dht").Logger()
	dhtLevel := level
	if override, ok := overrides["dht"]; ok {
		dhtLevel = override
	}
	if dhtLevel <= zerolog.DebugLevel {
		dht.Logger = func(v ...any) {
			dhtLog.Debug().Msg(dhtLogMessage(v...))
		}
	} else {
		// DHT call sites guard logging with Logger != nil. Keep it nil when
		// debug is disabled so hot paths do not build variadic arguments.
		dht.Logger = nil
	}
	return logFile, nil
}

func dhtLogMessage(v ...any) string {
	return strings.TrimSpace(fmt.Sprintln(v...))
}

func parseLogLevel(raw string) (zerolog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "trace":
		return zerolog.TraceLevel, nil
	case "debug":
		return zerolog.DebugLevel, nil
	case "", "info":
		return zerolog.InfoLevel, nil
	case "warn", "warning":
		return zerolog.WarnLevel, nil
	case "error":
		return zerolog.ErrorLevel, nil
	default:
		return 0, fmt.Errorf("expected one of: trace, debug, info, warn, error")
	}
}

func parseLogLevelOverrides(raw string) (map[string]zerolog.Level, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}

	items := strings.Split(raw, ",")
	overrides := make(map[string]zerolog.Level, len(items))
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}

		category, levelRaw, ok := strings.Cut(item, "=")
		if !ok {
			return nil, fmt.Errorf("invalid log level override %q, expected component=level", item)
		}

		category = strings.ToLower(strings.TrimSpace(category))
		if category == "" {
			return nil, fmt.Errorf("invalid log level override %q: component is empty", item)
		}

		level, err := parseLogLevel(levelRaw)
		if err != nil {
			return nil, fmt.Errorf("invalid log level override %q: %w", item, err)
		}
		overrides[category] = level
	}
	return overrides, nil
}

func newLogOutput(out io.Writer, filePath string, rotation LogFileOptions) (io.Writer, *lumberjack.Logger, error) {
	filePath = strings.TrimSpace(filePath)
	if filePath == "" {
		return out, nil, nil
	}

	if rotation.MaxSizeMB <= 0 {
		return nil, nil, fmt.Errorf("log file max size must be positive")
	}
	if rotation.MaxBackups < 0 {
		return nil, nil, fmt.Errorf("log file max backups cannot be negative")
	}
	if rotation.MaxAgeDays < 0 {
		return nil, nil, fmt.Errorf("log file max age cannot be negative")
	}

	dir := filepath.Dir(filePath)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, nil, fmt.Errorf("create log file directory %q: %w", dir, err)
		}
	}

	if info, err := os.Stat(filePath); err == nil && info.IsDir() {
		return nil, nil, fmt.Errorf("log file %q is a directory", filePath)
	}

	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("open log file %q: %w", filePath, err)
	}
	if err = file.Close(); err != nil {
		return nil, nil, fmt.Errorf("close log file %q: %w", filePath, err)
	}

	logFile := &lumberjack.Logger{
		Filename:   filePath,
		MaxSize:    rotation.MaxSizeMB,
		MaxBackups: rotation.MaxBackups,
		MaxAge:     rotation.MaxAgeDays,
		Compress:   rotation.Compress,
	}
	return io.MultiWriter(logFile, out), logFile, nil
}

func logWriter(out io.Writer, useJSON bool) io.Writer {
	if out == nil {
		out = os.Stderr
	}
	if useJSON {
		return out
	}

	console := zerolog.ConsoleWriter{
		Out:        out,
		TimeFormat: "2006-01-02 15:04:05",
	}
	console.FormatLevel = func(value any) string {
		return strings.ToUpper(fmt.Sprintf("%-5v", value))
	}
	console.FormatFieldName = func(value any) string {
		return fmt.Sprintf("%s=", value)
	}
	return console
}

type levelOverrideWriter struct {
	writer    io.Writer
	level     zerolog.Level
	overrides map[string]zerolog.Level
}

func (w levelOverrideWriter) Write(p []byte) (int, error) {
	return w.WriteLevel(zerolog.NoLevel, p)
}

func (w levelOverrideWriter) WriteLevel(level zerolog.Level, p []byte) (int, error) {
	if level != zerolog.NoLevel && level < w.levelForEvent(p) {
		return len(p), nil
	}
	n, err := w.writer.Write(p)
	if err != nil {
		return n, err
	}
	return len(p), nil
}

func (w levelOverrideWriter) levelForEvent(p []byte) zerolog.Level {
	component := eventComponent(p)
	if level, ok := w.overrides[component]; ok {
		return level
	}
	return w.level
}

func eventComponent(p []byte) string {
	var event struct {
		Component string `json:"component"`
	}
	if err := json.Unmarshal(p, &event); err != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(event.Component))
}
