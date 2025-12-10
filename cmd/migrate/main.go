package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"

	cfgtools "github.com/hesoyamTM/nbf-auth/pkg/config"
	"github.com/hesoyamTM/nbf-notification-service/internal/config"

	"github.com/pressly/goose/v3"
)

func main() {
	var (
		command       = flag.String("command", "", "goose command (up, down, status, create, etc.)")
		migration     = flag.Int64("migration", -1, "specific migration version for up-to/down-to")
		name          = flag.String("name", "", "name for create command")
		migrationType = flag.String("type", "sql", "type for create command (sql or go)")
		dir           = flag.String("dir", "./migrations", "migrations directory")
		configPath    = flag.String("config", "./config/local.yaml", "path to config file")
	)
	flag.Parse()

	cfg, err := cfgtools.ParseConfigByPath[config.Config](*configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	*dir, err = filepath.Abs(*dir)
	if err != nil {
		log.Fatalf("Failed to get absolute path: %v", err)
	}

	goose.SetTableName("service_migrations")
	goose.SetLogger(log.New(os.Stdout, "[migration] ", log.LstdFlags))

	switch *command {
	case "create":
		if *name == "" {
			log.Fatal("Name is required for create command")
		}
		if err := goose.Create(nil, *dir, *name, *migrationType); err != nil {
			log.Fatalf("Failed to create migration: %v", err)
		}
		log.Printf("Migration created: %s", *name)
		return

	case "up", "down", "status", "version":
		db, cleanup, err := initDatabase(cfg)
		if err != nil {
			log.Fatalf("Failed to connect to database: %v", err)
		}
		defer cleanup()

		if *migration != -1 {
			switch *command {
			case "up":
				if err := goose.UpTo(db, *dir, *migration); err != nil {
					log.Fatalf("Failed to run up-to: %v", err)
				}
			case "down":
				if err := goose.DownTo(db, *dir, *migration); err != nil {
					log.Fatalf("Failed to run down-to: %v", err)
				}
			}
		} else {
			ctx := context.Background()
			if err := goose.RunContext(ctx, *command, db, *dir); err != nil {
				log.Fatalf("Failed to run %s: %v", *command, err)
			}
		}

	default:
		log.Fatalf("Unknown command: %s", *command)
	}
}

func initDatabase(cfg *config.Config) (*sql.DB, func(), error) {
	connStr := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.User, cfg.Postgres.Password, cfg.Postgres.Database)

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, nil, err
	}

	cleanup := func() {
		if err := db.Close(); err != nil {
			log.Printf("Error closing database: %v", err)
		}
	}

	return db, cleanup, nil
}
