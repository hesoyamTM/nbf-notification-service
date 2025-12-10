package v1

import (
	"context"

	"github.com/google/uuid"
	"github.com/hesoyamTM/nbf-notification-service/internal/domain/notifications"
)

type NotificationService interface {
	GettingNotification(ctx context.Context, userID uuid.UUID) (<-chan notifications.Notification, error)
	StopGettingNotification(ctx context.Context, userID uuid.UUID) error
	GetNotificationList(ctx context.Context, userID uuid.UUID) ([]notifications.Notification, error)
	ReadNotifications(ctx context.Context, notificationIDs []uuid.UUID) error
}
