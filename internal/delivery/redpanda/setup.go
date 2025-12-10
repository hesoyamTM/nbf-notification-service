package redpanda

import (
	"context"
	"fmt"
	"sync"

	"github.com/IBM/sarama"
	"github.com/hesoyamTM/nbf-auth/pkg/logger"
	"go.uber.org/zap"
)

type RedpandaApp struct {
	consumerGroup sarama.ConsumerGroup

	notificationService NotificationService
	wg                  *sync.WaitGroup

	topics []string
}

func NewRedpandaApp(
	ctx context.Context,
	notificationService NotificationService,
	config Config,
) *RedpandaApp {
	const op = "redpanda.NewRedpandaApp"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		l.Error(op, zap.Error(err))
		return nil
	}

	l.Info("NewRedpandaApp")

	saramaCfg := sarama.NewConfig()
	saramaCfg.Version = sarama.V2_8_0_0

	consumerGroup, err := sarama.NewConsumerGroup(
		config.Brokers,
		config.GroupID,
		saramaCfg,
	)
	if err != nil {
		l.Error("failed to create consumer group", zap.Error(err))
		return nil
	}

	return &RedpandaApp{
		notificationService: notificationService,
		consumerGroup:       consumerGroup,
		wg:                  &sync.WaitGroup{},
		topics:              config.Topics,
	}
}

func (r *RedpandaApp) Run(ctx context.Context) error {
	const op = "redpanda.Run"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("Running consumer group")

	consumer := &Consumer{
		notificationService: r.notificationService,
		l:                   l,
	}

	r.wg.Go(func() {
		l.Info("Starting consumer group")

		if err := r.consumerGroup.Consume(
			ctx,
			r.topics,
			consumer,
		); err != nil {
			l.Error(op, zap.Error(err))
			return
		}
		if ctx.Err() != nil {
			l.Error(op, zap.Error(ctx.Err()))
			return
		}

		l.Info("Consumer group stopped")
	})

	l.Info("Run done")

	return nil
}

func (r *RedpandaApp) Stop(ctx context.Context) error {
	const op = "redpanda.Stop"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("Stop")

	r.wg.Wait()

	err = r.consumerGroup.Close()
	if err != nil {
		l.Error(op, zap.Error(err))
		return fmt.Errorf("%s: %w", op, err)
	}

	return nil
}
