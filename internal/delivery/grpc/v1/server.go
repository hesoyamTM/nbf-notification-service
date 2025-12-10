// Package v1 is the first version of the gRPC server
package v1

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/hesoyamTM/nbf-auth/pkg/logger"
	notificationv1 "github.com/hesoyamTM/nbf-protos/gen/go/notification"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type server struct {
	notificationv1.UnimplementedNotificationServiceServer

	notificationService NotificationService
}

func Register(grpcServer *grpc.Server, notificationService NotificationService) {
	s := &server{
		notificationService: notificationService,
	}
	notificationv1.RegisterNotificationServiceServer(grpcServer, s)
}

func (s *server) GetNotificationList(ctx context.Context, req *notificationv1.GetNotificationListRequest) (*notificationv1.GetNotificationListResponse, error) {
	const op = "server.GetNotificationList"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	l.Info("GetNotificationList")

	userID, err := uuid.Parse(req.UserId)
	if err != nil {
		l.Error("invalid user id", zap.Error(err))
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	notifications, err := s.notificationService.GetNotificationList(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	respNotifications := make([]*notificationv1.Notification, len(notifications))
	for i, notification := range notifications {
		respNotifications[i] = &notificationv1.Notification{
			Id:        notification.ID.String(),
			Title:     notification.Title,
			Body:      notification.Body,
			CreatedAt: timestamppb.New(notification.CreatedAt),
			Read:      notification.Read,
		}
	}

	return &notificationv1.GetNotificationListResponse{
		Notifications: respNotifications,
	}, nil
}

func (s *server) GettingNotification(req *notificationv1.GettingNotificationRequest,
	stream notificationv1.NotificationService_GettingNotificationServer,
) error {
	const op = "server.GettingNotification"

	l, err := logger.LoggerFromCtx(stream.Context())
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("GettingNotification")

	userID, err := uuid.Parse(req.UserId)
	if err != nil {
		l.Error("invalid user id", zap.Error(err))
		return fmt.Errorf("%s: %w", op, err)
	}

	ch, err := s.notificationService.GettingNotification(stream.Context(), userID)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	defer s.notificationService.StopGettingNotification(stream.Context(), userID)

	for {
		select {
		case notification, ok := <-ch:
			if !ok {
				return nil
			}

			if err := stream.Send(&notificationv1.GettingNotificationResponse{
				Notification: &notificationv1.Notification{
					Id:        notification.ID.String(),
					Title:     notification.Title,
					Body:      notification.Body,
					CreatedAt: timestamppb.New(notification.CreatedAt),
					Read:      notification.Read,
				},
			}); err != nil {
				return fmt.Errorf("%s: %w", op, err)
			}
		case <-stream.Context().Done():
			l.Info("GettingNotification done")

			return nil
		}
	}

	return nil
}

func (s *server) ReadNotifications(ctx context.Context, req *notificationv1.ReadNotificationsRequest) (*notificationv1.ReadNotificationsResponse, error) {
	const op = "server.ReadNotifications"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	l.Info("ReadNotifications")

	notificationsIDs := make([]uuid.UUID, len(req.GetNotificationIds()))
	for i, notificationID := range req.GetNotificationIds() {
		notificationsIDs[i], err = uuid.Parse(notificationID)
		if err != nil {
			l.Error("invalid notification id", zap.Error(err))
			return nil, fmt.Errorf("%s: %w", op, err)
		}
	}

	err = s.notificationService.ReadNotifications(ctx, notificationsIDs)
	if err != nil {
		l.Error("failed to read notifications", zap.Error(err))
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	return &notificationv1.ReadNotificationsResponse{}, nil
}
