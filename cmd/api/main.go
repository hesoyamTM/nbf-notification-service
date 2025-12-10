package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	cfgtools "github.com/hesoyamTM/nbf-auth/pkg/config"
	"github.com/hesoyamTM/nbf-auth/pkg/logger"
	"github.com/hesoyamTM/nbf-notification-service/internal/adapters/repostories/notification/psql"
	"github.com/hesoyamTM/nbf-notification-service/internal/config"
	v1 "github.com/hesoyamTM/nbf-notification-service/internal/delivery/grpc/v1"
	"github.com/hesoyamTM/nbf-notification-service/internal/delivery/redpanda"
	"github.com/hesoyamTM/nbf-notification-service/internal/usecases/notification"
	"go.uber.org/zap"
)

func main() {
	cfg := cfgtools.MustParseConfig[config.Config]()

	ctx := context.Background()

	ctx, err := logger.SetupLogger(ctx, cfg.Env)
	if err != nil {
		log.Fatal("SetupLogger", zap.Error(err))
	}

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		log.Fatal("failed to get logger", zap.Error(err))
	}

	l.Info("Starting API")

	notificationRepository, err := psql.NewNotificationRepository(ctx, cfg.Postgres)
	if err != nil {
		l.Error("failed to create notification repository", zap.Error(err))
		return
	}

	notificationService := notification.NewNotificationService(ctx, notificationRepository)

	grpcApp, err := v1.NewGrpcApp(ctx, cfg.Grpc, notificationService)
	if err != nil {
		l.Error("failed to create gRPC app", zap.Error(err))
		return
	}
	redpandaApp := redpanda.NewRedpandaApp(ctx, notificationService, cfg.Redpanda)

	go func() {
		err := redpandaApp.Run(ctx)
		if err != nil {
			l.Error("failed to run redpanda app", zap.Error(err))
			return
		}
	}()

	go func() {
		err := grpcApp.Run(ctx)
		if err != nil {
			l.Error("failed to run gRPC app", zap.Error(err))
			return
		}
	}()

	l.Info("Application started")

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop

	l.Info("Application stopped")

	err = redpandaApp.Stop(ctx)
	if err != nil {
		l.Error("failed to stop redpanda app", zap.Error(err))
		return
	}

	err = grpcApp.Stop(ctx)
	if err != nil {
		l.Error("failed to stop gRPC app", zap.Error(err))
		return
	}
}
