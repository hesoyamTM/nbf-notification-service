// Package notification provides a service to receive notifications
package notification

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/hesoyamTM/nbf-auth/pkg/logger"
	"github.com/hesoyamTM/nbf-notification-service/internal/domain/notifications"
)

type NotificationService struct {
	notificationRepository notifications.NotificationRepository

	connections map[uuid.UUID]chan<- notifications.Notification
}

func NewNotificationService(ctx context.Context,
	notificationRepository notifications.NotificationRepository,
) *NotificationService {
	return &NotificationService{
		notificationRepository: notificationRepository,
		connections:            make(map[uuid.UUID]chan<- notifications.Notification),
	}
}

func (s *NotificationService) GetNotificationList(ctx context.Context, userID uuid.UUID) ([]notifications.Notification, error) {
	const op = "notification.GetNotificationList"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	l.Info("GetNotificationList")

	notifications, err := s.notificationRepository.GetNotificationList(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	l.Info("GetNotificationList done")

	return notifications, nil
}

func (s *NotificationService) GettingNotification(ctx context.Context, userID uuid.UUID) (<-chan notifications.Notification, error) {
	const op = "notification.GettingNotification"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	l.Info("GettingNotification")

	if _, ok := s.connections[userID]; ok {
		return nil, fmt.Errorf("%s: already getting notifications", op)
	}

	ch := make(chan notifications.Notification)
	s.connections[userID] = ch

	l.Info("GettingNotification done")

	return ch, nil
}

func (s *NotificationService) StopGettingNotification(ctx context.Context, userID uuid.UUID) error {
	const op = "notification.StopGettingNotification"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("StopGettingNotification")

	close(s.connections[userID])
	delete(s.connections, userID)

	l.Info("StopGettingNotification done")

	return nil
}

func (s *NotificationService) ReadNotifications(ctx context.Context, notificationIDs []uuid.UUID) error {
	const op = "notification.ReadNotifications"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("ReadNotifications")

	err = s.notificationRepository.ReadNotifications(ctx, notificationIDs)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("ReadNotifications done")

	return nil
}

func (s *NotificationService) SendNotification(ctx context.Context, userID uuid.UUID, title, body string) error {
	const op = "notification.SendNotification"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("SendNotification")

	notification := notifications.NewNotification(title, body, userID)
	err = s.notificationRepository.CreateNotification(ctx, notification)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	go func() {
		ch, ok := s.connections[userID]
		if !ok {
			return
		}

		ch <- notification
	}()

	l.Info("SendNotification done")

	return nil
}
