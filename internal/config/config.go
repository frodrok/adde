package config

import (
	"fmt"
	"strings"

	"github.com/spf13/viper"
)

type Config struct {
	Ingest    IngestConfig    `mapstructure:"ingest"`
	Storage   StorageConfig   `mapstructure:"storage"`
	DeadLetter DeadLetterConfig `mapstructure:"dead_letter"`
	Retention RetentionConfig  `mapstructure:"retention"`
	Auth      AuthConfig      `mapstructure:"auth"`
}

type IngestConfig struct {
	Kafka KafkaConfig `mapstructure:"kafka"`
	REST  RESTConfig  `mapstructure:"rest"`
}

type KafkaConfig struct {
	Enabled  bool      `mapstructure:"enabled"`
	Brokers  []string  `mapstructure:"brokers"`
	Topic    string    `mapstructure:"topic"`
	GroupID  string    `mapstructure:"group_id"`
	TLS      TLSConfig `mapstructure:"tls"`
}

type TLSConfig struct {
	Enabled    bool   `mapstructure:"enabled"`
	CACert     string `mapstructure:"ca_cert"`
	ClientCert string `mapstructure:"client_cert"`
	ClientKey  string `mapstructure:"client_key"`
}

type RESTConfig struct {
	Enabled bool `mapstructure:"enabled"`
	Port    int  `mapstructure:"port"`
}

type StorageConfig struct {
	Backend  string         `mapstructure:"backend"`
	Postgres PostgresConfig `mapstructure:"postgres"`
	FalkorDB FalkorDBConfig `mapstructure:"falkordb"`
}

type PostgresConfig struct {
	DSN string `mapstructure:"dsn"`
}

type FalkorDBConfig struct {
	Host string `mapstructure:"host"`
	Port int    `mapstructure:"port"`
}

type DeadLetterConfig struct {
	Backend string `mapstructure:"backend"`
	Topic   string `mapstructure:"topic"`
}

type RetentionConfig struct {
	Enabled        bool           `mapstructure:"enabled"`
	DefaultTTLDays int            `mapstructure:"default_ttl_days"`
	PerTable       map[string]int `mapstructure:"per_table"`
	PurgeSchedule  string         `mapstructure:"purge_schedule"`
}

type AuthConfig struct {
	AdminKey string `mapstructure:"admin_key"`
}

func Load(path string) (*Config, error) {
	v := viper.New()

	v.SetConfigFile(path)
	v.SetEnvPrefix("ADDE")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("reading config: %w", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshalling config: %w", err)
	}

	if cfg.Auth.AdminKey == "" {
		return nil, fmt.Errorf("auth.admin_key must be set (or ADDE_AUTH_ADMIN_KEY env var)")
	}

	return &cfg, nil
}