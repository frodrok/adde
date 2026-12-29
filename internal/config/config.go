package config

import (
	"fmt"
	"strings"

	"github.com/spf13/viper"
)

type Config struct {
	Ingest  IngestConfig  `mapstructure:"ingest"`
	Storage StorageConfig `mapstructure:"storage"`
	Auth    AuthConfig    `mapstructure:"auth"`
	Chain   ChainConfig   `mapstructure:"chain"`
}

type ChainConfig struct {
	Key string `mapstructure:"key"`
}

type IngestConfig struct {
	Kafka KafkaConfig `mapstructure:"kafka"`
	REST  RESTConfig  `mapstructure:"rest"`
}

type KafkaConfig struct {
	Enabled         bool      `mapstructure:"enabled"`
	Brokers         []string  `mapstructure:"brokers"`
	Topic           string    `mapstructure:"topic"`
	DeadLetterTopic string    `mapstructure:"dead_letter_topic"`
	GroupID         string    `mapstructure:"group_id"`
	TLS             TLSConfig `mapstructure:"tls"`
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
	Postgres PostgresConfig `mapstructure:"postgres"`
}

type PostgresConfig struct {
	DSN string `mapstructure:"dsn"`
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

	if !cfg.Ingest.REST.Enabled && !cfg.Ingest.Kafka.Enabled {
		return nil, fmt.Errorf("enable at least one of ingest.rest and ingest.kafka")
	}
	if k := cfg.Ingest.Kafka; k.Enabled {
		if len(k.Brokers) == 0 || k.Topic == "" || k.GroupID == "" || k.DeadLetterTopic == "" {
			return nil, fmt.Errorf("ingest.kafka needs brokers, topic, group_id and dead_letter_topic")
		}
		if k.Topic == k.DeadLetterTopic {
			return nil, fmt.Errorf("ingest.kafka.dead_letter_topic must differ from topic")
		}
	}

	return &cfg, nil
}
