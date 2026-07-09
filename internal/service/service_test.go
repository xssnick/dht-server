package service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunStopsAfterCreatingConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")

	err := Run(Options{
		ConfigPath: path,
		ExternalIPLookup: func(context.Context) (string, error) {
			return "8.8.4.4", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"public_addr": "8.8.4.4:6302"`) {
		t.Fatalf("generated config does not contain detected public addr: %s", data)
	}
}
