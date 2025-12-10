// Package config provides configuration for the application.
package config

import (
	"github.com/hesoyamTM/nbf-notification-service/internal/adapters/repostories/notification/psql"
	grpcv1 "github.com/hesoyamTM/nbf-notification-service/internal/delivery/grpc/v1"
	"github.com/hesoyamTM/nbf-notification-service/internal/delivery/redpanda"
)

type Config struct {
	Env      string          `yaml:"env"`
	Grpc     grpcv1.Config   `yaml:"grpc"`
	Postgres psql.Config     `yaml:"postgres"`
	Redpanda redpanda.Config `yaml:"redpanda"`
}
