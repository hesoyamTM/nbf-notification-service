// Package psql provides a repository for the notification service.
package psql

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/hesoyamTM/nbf-auth/pkg/logger"
	"github.com/hesoyamTM/nbf-notification-service/internal/domain/notifications"
	"github.com/jmoiron/sqlx"
	"go.uber.org/zap"
)

type NotificationRepository struct {
	db *sqlx.DB
}

func NewNotificationRepository(ctx context.Context, cfg Config) (*NotificationRepository, error) {
	const op = "psql.NewNotificationRepository"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	connStr := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database)

	db, err := sqlx.Connect("postgres", connStr)
	if err != nil {
		l.Error("Failed to connect to database", zap.Error(err))
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	if err := db.Ping(); err != nil {
		l.Error("Failed to ping database", zap.Error(err))
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	if err := Migrate(ctx, db.DB, cfg.MigrationDir); err != nil {
		l.Error("Failed to migrate database", zap.Error(err))
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	return &NotificationRepository{db: db}, nil
}

func (r *NotificationRepository) GetNotificationList(ctx context.Context, userID uuid.UUID) ([]notifications.Notification, error) {
	const op = "psql.GetNotificationList"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	l.Info("GetNotificationList", zap.String("userID", userID.String()))

	query := `SELECT * FROM notifications WHERE user_id = $1`

	notifications := []notifications.Notification{}
	err = r.db.SelectContext(ctx, &notifications, query, userID)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	l.Info("GetNotificationList done", zap.Int("count", len(notifications)))

	return notifications, nil
}

func (r *NotificationRepository) ReadNotifications(ctx context.Context, notificationIDs []uuid.UUID) error {
	const op = "psql.ReadNotifications"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("ReadNotifications", zap.Int("count", len(notificationIDs)))

	query := `UPDATE notifications SET is_read = TRUE WHERE id = ANY($1)`

	_, err = r.db.ExecContext(ctx, query, notificationIDs)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("ReadNotifications done")

	return nil
}

func (r *NotificationRepository) CreateNotification(ctx context.Context, notification notifications.Notification) error {
	const op = "psql.CreateNotification"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("CreateNotification", zap.String("userID", notification.UserID.String()))

	query := `INSERT INTO notifications (id, user_id, title, body, created_at, is_read) VALUES ($1, $2, $3, $4, $5, $6)`

	_, err = r.db.ExecContext(ctx, query,
		notification.ID,
		notification.UserID,
		notification.Title,
		notification.Body,
		notification.CreatedAt,
		notification.Read,
	)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("CreateNotification done")

	return nil
}
