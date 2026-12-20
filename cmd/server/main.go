package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mrchypark/compos/internal/server"
	"github.com/mrchypark/compos/internal/store"
)

func main() {
	if err := runServer(); err != nil {
		log.Fatal(err)
	}
}

func runServer() (result error) {
	bind := flag.String("bind", env("COMPOS_BIND", "127.0.0.1:3000"), "listen address")
	database := flag.String("database", env("COMPOS_SQLITE_PATH", "compos.sqlite"), "SQLite database path")
	executor := flag.String("executor", env("COMPOS_EXECUTOR_URL", ""), "optional external workflow executor service URL")
	backup := flag.String("backup", "", "write an online backup and exit")
	healthcheck := flag.String("healthcheck", "", "check HTTP health URL and exit")
	flag.Parse()
	if *healthcheck != "" {
		return checkHealth(*healthcheck)
	}
	shutdown, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// Stop waiting for quorum on interrupted startup, but once open keep the
	// runtime alive through HTTP drain and Local's final backup in Close.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var db *store.Store
	var err error
	_, sqliteSet := os.LookupEnv("COMPOS_SQLITE_PATH")
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "database" {
			sqliteSet = true
		}
	})
	config, managed, err := storageConfig(sqliteSet)
	if err != nil {
		return err
	}
	stopStartupCancel := context.AfterFunc(shutdown, cancel)
	rhizaMemberCount := 0
	if managed {
		log.Print("EXPERIMENTAL UNSAFE managed Rhiza: no durable original-request inbox or cross-Pod coordination; isolated tests only")
		db, err = store.OpenManagedRhiza(ctx)
	} else if config != nil {
		rhizaMemberCount = len(config.Members)
		db, err = store.OpenDirectRhizaApp(ctx)
	} else {
		db, err = store.Open(ctx, store.Options{Path: *database})
	}
	stopStartupCancel()
	if err != nil {
		return err
	}
	defer func() {
		if err := db.Close(); err != nil {
			result = errors.Join(result, fmt.Errorf("close database: %w", err))
		}
	}()
	if *backup != "" {
		return db.Backup(shutdown, *backup)
	}
	maintenanceDone := make(chan struct{})
	maintenanceStopped := make(chan struct{})
	defer func() { close(maintenanceDone); <-maintenanceStopped }()
	go func() {
		defer close(maintenanceStopped)
		ticker := time.NewTicker(24 * time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := db.Optimize(shutdown); err != nil {
					log.Printf("sqlite planner optimization failed: %v", err)
				}
			case <-maintenanceDone:
				return
			}
		}
	}()
	handler := server.New(db)
	defer func() { result = errors.Join(result, handler.Close()) }()
	if *executor != "" {
		if err := handler.EnableExecutor(*executor, os.Getenv("COMPOS_EXECUTOR_TOKEN")); err != nil {
			return err
		}
	}
	listener, err := net.Listen("tcp", *bind)
	if err != nil {
		return err
	}
	if managed {
		log.Print("compos-server topology=experimental-unsafe/managed-rhiza")
	} else {
		log.Printf("compos-server topology=%s", topologyLabel(db.Kind(), rhizaMemberCount))
	}
	log.Printf("compos-server listening on http://%s", listener.Addr())
	return serveUntilDrained(shutdown, listener, db.WithGuardProbe(handler), 10*time.Second)
}

func topologyLabel(storage string, members int) string {
	if storage == "sqlite" {
		return "standalone/sqlite"
	}
	if members > 1 {
		return "ha/rhiza"
	}
	return "standalone/rhiza"
}

func checkHealth(url string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck returned status %d", resp.StatusCode)
	}
	return nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
