package notifications

import (
	"context"

	"github.com/google/uuid"
)

type NotificationRepository interface {
	GetNotificationList(ctx context.Context, userID uuid.UUID) ([]Notification, error)
	ReadNotifications(ctx context.Context, notificationIDs []uuid.UUID) error
	CreateNotification(ctx context.Context, notification Notification) error
}
