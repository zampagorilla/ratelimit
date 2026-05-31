package main

import (
	"flag"
	"fmt"
	"os"
	"time"
)

type Config struct {
	Port       int
	MaxWorkers int
	Timeout    time.Duration
	LogLevel   string
}

func main() {
	cfg := parseFlags()

	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() Config {
	cfg := Config{}
	flag.IntVar(&cfg.Port, "port", 8080, "server port")
	flag.IntVar(&cfg.MaxWorkers, "workers", 10, "max concurrent workers")
	flag.DurationVar(&cfg.Timeout, "timeout", 30*time.Second, "request timeout")
	flag.StringVar(&cfg.LogLevel, "log", "info", "log level")
	flag.Parse()
	return cfg
}

func run(cfg Config) error {
	limiter := NewRateLimiter(cfg.MaxWorkers, cfg.Timeout)
	defer limiter.Close()

	fmt.Printf("Rate limiter started on port %d\n", cfg.Port)
	fmt.Printf("Max workers: %d\n", cfg.MaxWorkers)
	fmt.Printf("Timeout: %s\n", cfg.Timeout)

	select {}
}
