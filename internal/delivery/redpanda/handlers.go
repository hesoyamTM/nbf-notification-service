package redpanda

import (
	"context"
	"encoding/json"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

func (c *Consumer) handleMatcherGroupRequestSent(
	ctx context.Context,
	l *zap.Logger,
	message *sarama.ConsumerMessage,
) error {
	const op = "handleMatcherGroupRequestSent"
	l.Info(op, zap.String("topic", message.Topic))

	var dto MatcherGroupRequestSent
	err := json.Unmarshal(message.Value, &dto)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	ownerID, err := uuid.Parse(dto.Group.OwnderID)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	err = c.notificationService.SendNotification(
		ctx,
		ownerID,
		"Новая заявка",
		"Пользователь хочет присоединиться к группе",
	)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	return nil
}

func (c *Consumer) handleMatcherGroupRequestAccepted(
	ctx context.Context,
	l *zap.Logger,
	message *sarama.ConsumerMessage,
) error {
	const op = "handleMatcherGroupRequestAccepted"

	l.Info(op, zap.String("topic", message.Topic))

	var dto MatcherGroupRequestAccepted
	err := json.Unmarshal(message.Value, &dto)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	userID, err := uuid.Parse(dto.Request.UserID)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	err = c.notificationService.SendNotification(
		ctx,
		userID,
		"Заявка принята",
		"Владелец группы принял ваш запрос",
	)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	return nil
}

func (c *Consumer) handleMatcherGroupRequestRejected(
	ctx context.Context,
	l *zap.Logger,
	message *sarama.ConsumerMessage,
) error {
	const op = "handleMatcherGroupRequestRejected"

	l.Info(op, zap.String("topic", message.Topic))

	var dto MatcherGroupRequestRejected
	err := json.Unmarshal(message.Value, &dto)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	userID, err := uuid.Parse(dto.Request.UserID)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	err = c.notificationService.SendNotification(
		ctx,
		userID,
		"Заявка отклонена",
		"Владелец группы отклонил ваш запрос",
	)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	return nil
}

func (c *Consumer) handleMatcherGroupMemberLeft(
	ctx context.Context,
	l *zap.Logger,
	message *sarama.ConsumerMessage,
) error {
	const op = "handlMatcherGroupMemberLeft"

	l.Info(op, zap.String("topic", message.Topic))

	var dto MatcherGroupUserLeft
	err := json.Unmarshal(message.Value, &dto)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	ownerID, err := uuid.Parse(dto.Group.OwnerID)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	err = c.notificationService.SendNotification(
		ctx,
		ownerID,
		"Группа",
		"Пользователь покинул группу",
	)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	return nil
}

func (c *Consumer) handleMatcherGroupMemberKicked(
	ctx context.Context,
	l *zap.Logger,
	message *sarama.ConsumerMessage,
) error {
	const op = "handlMatcherGroupMemberKicked"

	l.Info(op, zap.String("topic", message.Topic))

	var dto MatcherGroupUserKicked
	err := json.Unmarshal(message.Value, &dto)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	userID, err := uuid.Parse(dto.UserID)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	err = c.notificationService.SendNotification(
		ctx,
		userID,
		"Группа",
		"Вы были исключены из группы",
	)
	if err != nil {
		l.Error(op, zap.Error(err))
		return err
	}

	return nil
}
