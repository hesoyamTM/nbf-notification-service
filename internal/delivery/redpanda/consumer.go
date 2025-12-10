// Package redpanda provides transport layer for recieving events from redpanda
package redpanda

import (
	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

type Consumer struct {
	notificationService NotificationService

	topicHandlers map[string]TopicHandler
	l             *zap.Logger
}

func (c *Consumer) Setup(session sarama.ConsumerGroupSession) error {
	return nil
}

func (c *Consumer) Cleanup(session sarama.ConsumerGroupSession) error {
	return nil
}

func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	c.l.Info("Consumer Claim", zap.String("topic", claim.Topic()))

	c.topicHandlers = map[string]TopicHandler{
		"matcher.group.join-request": c.handleMatcherGroupRequestSent,
		"matcher.group.accepted":     c.handleMatcherGroupRequestAccepted,
		"matcher.group.rejected":     c.handleMatcherGroupRequestRejected,
		"matcher.group.leave":        c.handleMatcherGroupMemberLeft,
		"matcher.group.kick":         c.handleMatcherGroupMemberKicked,
	}

	for message := range claim.Messages() {
		c.l.Info("Consumer Message", zap.String("topic", claim.Topic()))

		topicHandler, ok := c.topicHandlers[claim.Topic()]
		if !ok {
			c.l.Error("Consumer Message",
				zap.String("topic", claim.Topic()),
			)
			continue
		}

		err := topicHandler(session.Context(), c.l, message)
		if err != nil {
			c.l.Error("Consumer Message",
				zap.String("topic", claim.Topic()),
				zap.Error(err),
			)
		}

		session.MarkMessage(message, "")
	}

	return nil
}
