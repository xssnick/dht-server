package service

import (
	"testing"

	"dht-server/internal/dht"
)

func TestDHTLogMessage(t *testing.T) {
	tests := []struct {
		name string
		args []any
		want string
	}{
		{
			name: "debug message parts",
			args: []any{"[DHT DEBUG] answering", "dht.Node", "qid", "abc"},
			want: "[DHT DEBUG] answering dht.Node qid abc",
		},
		{
			name: "colon suffix",
			args: []any{"bad dht node:", "invalid signature"},
			want: "bad dht node: invalid signature",
		},
		{
			name: "empty",
			want: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := dhtLogMessage(tt.args...)
			if got != tt.want {
				t.Fatalf("dhtLogMessage() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSetupLoggerDHTDebugActivation(t *testing.T) {
	original := dht.Logger
	t.Cleanup(func() {
		dht.Logger = original
	})

	tests := []struct {
		name      string
		verbosity string
		types     string
		want      bool
	}{
		{
			name:      "info default",
			verbosity: "info",
		},
		{
			name:      "unrelated debug override",
			verbosity: "info",
			types:     "server=debug",
		},
		{
			name:      "global debug",
			verbosity: "debug",
			want:      true,
		},
		{
			name:      "global trace",
			verbosity: "trace",
			want:      true,
		},
		{
			name:      "dht debug override",
			verbosity: "info",
			types:     "dht=debug",
			want:      true,
		},
		{
			name:      "normalized dht trace override",
			verbosity: "warn",
			types:     " DHT = TRACE ",
			want:      true,
		},
		{
			name:      "dht info override disables global debug",
			verbosity: "debug",
			types:     "dht=info",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := SetupLogger(LogOptions{
				Verbosity: tt.verbosity,
				Types:     tt.types,
				JSON:      true,
			})
			if err != nil {
				t.Fatalf("SetupLogger() error = %v", err)
			}
			if got := dht.Logger != nil; got != tt.want {
				t.Fatalf("dht.Logger enabled = %v, want %v", got, tt.want)
			}
		})
	}
}
