package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"

	"dht-server/internal/config"
	"dht-server/internal/service"

	"github.com/rs/zerolog/log"
)

var GitCommit = "unknown"

func main() {
	configPath := flag.String("config", "config.json", "path to config.json")
	globalConfigURL := flag.String("global-config-url", config.DefaultGlobalConfigURL, "global config URL used when global_config_path does not exist")
	globalConfigReplaceURL := flag.String("global-config", "", "download TON global config from URL and replace the configured file before start")
	skipConfigCheck := flag.Bool("skip-cfg-check", false, "continue startup after creating a missing config file")
	printSigned := flag.Bool(
		"print-signed",
		false,
		"print this node as a signed dht.static_nodes.nodes JSON element and exit; stop the node first when storage is enabled",
	)
	version := flag.Bool("version", false, "print build version and exit")
	verbosity := flag.String("verbosity", "info", "log verbosity: trace, debug, info, warn, error")
	logTypes := flag.String("log-types", "", "component log verbosity overrides, comma-separated: dht=debug,server=warn")
	logJSON := flag.Bool("log-json", false, "write logs as JSON instead of pretty console")
	interactive := flag.Bool("interactive", false, "read console commands from stdin")
	pprofAddr := flag.String("pprof-addr", "", "listen address for net/http/pprof, disabled by default")
	logFilePath := flag.String("log-file", "", "path to rotating log file, disabled by default")
	logFileDefaults := service.DefaultLogFileOptions()
	logFileMaxSize := flag.Int("log-file-max-size", logFileDefaults.MaxSizeMB, "maximum log file size in megabytes before rotation")
	logFileMaxBackups := flag.Int("log-file-max-backups", logFileDefaults.MaxBackups, "maximum rotated log files to keep, 0 keeps all")
	logFileMaxAge := flag.Int("log-file-max-age", logFileDefaults.MaxAgeDays, "maximum days to keep rotated log files, 0 keeps all")
	logFileCompress := flag.Bool("log-file-compress", false, "compress rotated log files")
	flag.Parse()

	if *version {
		fmt.Fprintln(os.Stdout, GitCommit)
		return
	}

	logFile, err := service.SetupLogger(service.LogOptions{
		Verbosity: *verbosity,
		Types:     *logTypes,
		JSON:      *logJSON,
		FilePath:  *logFilePath,
		File: service.LogFileOptions{
			MaxSizeMB:  *logFileMaxSize,
			MaxBackups: *logFileMaxBackups,
			MaxAgeDays: *logFileMaxAge,
			Compress:   *logFileCompress,
		},
	})
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "bad logging config: %v\n", err)
		os.Exit(2)
	}
	if logFile != nil {
		defer logFile.Close()
	}

	effectiveGlobalConfigURL := *globalConfigURL
	replaceGlobalConfig := false
	if raw := strings.TrimSpace(*globalConfigReplaceURL); raw != "" {
		effectiveGlobalConfigURL = raw
		replaceGlobalConfig = true
	}

	if *printSigned {
		if err = service.PrintSignedNode(context.Background(), *configPath, effectiveGlobalConfigURL, replaceGlobalConfig, os.Stdout); err != nil {
			log.Error().Err(err).Msg("print signed dht node failed")
			os.Exit(1)
		}
		return
	}

	opts := service.Options{
		ConfigPath:          *configPath,
		GlobalConfigURL:     effectiveGlobalConfigURL,
		ReplaceGlobalConfig: replaceGlobalConfig,
		SkipConfigCheck:     *skipConfigCheck,
		PprofAddr:           *pprofAddr,
		ExternalIPLookup:    config.DetectExternalIP,
	}
	if *interactive {
		opts.ConsoleInput = os.Stdin
		opts.ConsoleOutput = os.Stdout
	}

	if err = service.Run(opts); err != nil {
		log.Error().Err(err).Msg("dht server failed")
		os.Exit(1)
	}
}
