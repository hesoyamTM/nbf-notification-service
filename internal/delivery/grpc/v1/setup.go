package v1

import (
	"context"
	"fmt"
	"net"

	"github.com/hesoyamTM/nbf-auth/pkg/logger"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type GrpcApp struct {
	server *grpc.Server
	host   string
	port   int
}

// NewGrpcApp creates a new gRPC server
func NewGrpcApp(
	ctx context.Context,
	config Config,
	notificationService NotificationService,
) (*GrpcApp, error) {
	const op = "grpc.NewGrpcApp"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	l.Info("NewGrpcApp")

	loggingUnaryInterceptor, err := logger.NewLoggingInterceptor(ctx)
	if err != nil {
		l.Error(op, zap.Error(err))
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	loggingStreamInterceptor, err := logger.NewLoggingStreamServerInterceptor(ctx)
	if err != nil {
		l.Error(op, zap.Error(err))
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	opts := []grpc.ServerOption{
		grpc.UnaryInterceptor(loggingUnaryInterceptor),
		grpc.StreamInterceptor(loggingStreamInterceptor),
	}

	s := grpc.NewServer(opts...)

	Register(s, notificationService)
	reflection.Register(s)

	return &GrpcApp{
		server: s,
		host:   config.Host,
		port:   config.Port,
	}, nil
}

// Run starts the gRPC server
func (g *GrpcApp) Run(ctx context.Context) error {
	const op = "grpc.Run"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("Run")

	lis, err := net.Listen("tcp", fmt.Sprintf("%s:%d", g.host, g.port))
	if err != nil {
		l.Error(op, zap.Error(err))
		return fmt.Errorf("%s: %w", op, err)
	}

	g.server.Serve(lis)

	return nil
}

func (g *GrpcApp) Stop(ctx context.Context) error {
	const op = "grpc.Stop"

	l, err := logger.LoggerFromCtx(ctx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}

	l.Info("Stop")

	g.server.GracefulStop()

	return nil
}
