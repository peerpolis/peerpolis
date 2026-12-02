package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/version"
)

func resolveDefaultGRPCAddr() string {
	if env := strings.TrimSpace(os.Getenv("PEERPOLIS_GRPC_ADDR")); env != "" {
		return env
	}
	if paths, err := config.ResolvePaths(""); err == nil && paths.GRPCSocketPath != "" {
		if _, serr := os.Stat(paths.GRPCSocketPath); serr == nil {
			return paths.DefaultGRPCSocketAddr()
		}
		if os.Getenv("XDG_RUNTIME_DIR") != "" {
			return paths.DefaultGRPCSocketAddr()
		}
	}
	return config.DefaultGRPCAddr
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "peerpolis-tui: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("peerpolis-tui", flag.ContinueOnError)
	var (
		addr        string
		refresh     time.Duration
		showVersion bool
	)
	fs.StringVar(&addr, "addr", resolveDefaultGRPCAddr(), "peerpolisd gRPC address (unix:///path/to/sock or 127.0.0.1:17421)")
	fs.DurationVar(&refresh, "refresh", defaultRefreshInterval, "Dashboard telemetry refresh interval")
	fs.BoolVar(&showVersion, "version", false, "Print build version and exit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if showVersion {
		_, err := fmt.Fprintf(os.Stdout, "peerpolis-tui %s\n", version.String())
		return err
	}

	client, err := DialGRPC(addr)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }()

	model := NewModel(client, addr, refresh)
	prog := tea.NewProgram(model, tea.WithAltScreen())
	_, err = prog.Run()
	return err
}
