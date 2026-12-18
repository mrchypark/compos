package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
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
	conductor := flag.String("conductor", env("COMPOS_CONDUCTOR_URL", ""), "optional Conductor execution service URL")
	searchURL := flag.String("meilisearch", env("COMPOS_MEILISEARCH_URL", ""), "optional Meilisearch URL")
	searchIndex := flag.String("search-index", env("COMPOS_MEILISEARCH_INDEX_UID", "compos-objects"), "Meilisearch index UID")
	backup := flag.String("backup", "", "write an online backup and exit")
	flag.Parse()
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
	syncerWorkspaceID := os.Getenv("COMPOS_SEARCH_SYNCER_WORKSPACE_ID")
	if err := handler.ConfigureSearchSyncer(syncerWorkspaceID); err != nil {
		return err
	}
	if err := handler.EnableSearch(*searchURL, *searchIndex, os.Getenv("COMPOS_MEILISEARCH_API_KEY")); err != nil {
		return err
	}
	if *conductor != "" {
		if err := handler.EnableConductor(*conductor, os.Getenv("COMPOS_CONDUCTOR_TOKEN")); err != nil {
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

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
