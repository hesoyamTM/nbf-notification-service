package redpanda

import (
	"context"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type NotificationService interface {
	SendNotification(ctx context.Context, userID uuid.UUID, title, body string) error
}

type TopicHandler func(
	ctx context.Context,
	log *zap.Logger,
	message *sarama.ConsumerMessage,
) error
