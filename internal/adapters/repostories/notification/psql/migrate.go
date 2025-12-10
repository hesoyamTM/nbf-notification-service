package psql

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"

	"github.com/hesoyamTM/nbf-auth/pkg/logger"
	"github.com/pressly/goose/v3"
	"go.uber.org/zap"

	_ "github.com/lib/pq"
)

type MigrattionLogger struct {
	l *zap.Logger
}

func NewMigrationLogger(l *zap.Logger) *MigrattionLogger {
	return &MigrattionLogger{l: l}
}

func (m *MigrattionLogger) Fatalf(format string, v ...any) {
	m.l.Fatal(fmt.Sprintf(format, v...))
}

func (m *MigrattionLogger) Printf(format string, v ...any) {
	m.l.Info(fmt.Sprintf(format, v...))
}

// Migrate runs all the migrations
func Migrate(ctx context.Context, db *sql.DB, dir string) error {
	const op = "psql.Migrate"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	absDir, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("Migrating database", zap.String("dir", absDir))

	goose.SetTableName("service_migrations")
	goose.SetLogger(NewMigrationLogger(l))

	if err := goose.Up(db, absDir); err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	if err := goose.Status(db, absDir); err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	return nil
}
