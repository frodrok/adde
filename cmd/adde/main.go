package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/frodrok/adde/internal/auth"
	"github.com/frodrok/adde/internal/chain"
	"github.com/frodrok/adde/internal/config"
	"github.com/frodrok/adde/internal/ingest/kafka"
	"github.com/frodrok/adde/internal/ingest/rest"
	"github.com/frodrok/adde/internal/storage/postgres"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
)

func main() {
	log := zerolog.New(os.Stdout).With().Timestamp().Logger()
	if err := run(log); err != nil {
		log.Fatal().Err(err).Msg("adde stopped")
	}
}

func run(log zerolog.Logger) error {
	path := os.Getenv("ADDE_CONFIG")
	if path == "" {
		path = "config.yaml"
	}
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	key, err := chain.NewKey(cfg.Chain.Key)
	if err != nil {
		return fmt.Errorf("chain.key (ADDE_CHAIN_KEY): %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := postgres.New(ctx, cfg.Storage.Postgres.DSN, key)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		return fmt.Errorf("running migrations: %w", err)
	}

	// If one part fails, the other is stopped too.
	g, ctx := errgroup.WithContext(ctx)

	if cfg.Ingest.Kafka.Enabled {
		consumer, err := kafka.New(cfg.Ingest.Kafka, cfg.Ingest.Kafka.DeadLetterTopic, store, log)
		if err != nil {
			return err
		}
		g.Go(func() error { return consumer.Run(ctx) })
		log.Info().Str("topic", cfg.Ingest.Kafka.Topic).Msg("reading from kafka")
	}

	if cfg.Ingest.REST.Enabled {
		srv := &http.Server{
			Addr:         fmt.Sprintf(":%d", cfg.Ingest.REST.Port),
			Handler:      rest.NewHandler(store, auth.NewService(store, cfg.Auth.AdminKey), log).Router(),
			ReadTimeout:  10 * time.Second,
			WriteTimeout: 10 * time.Second,
		}
		g.Go(func() error {
			log.Info().Str("addr", srv.Addr).Msg("REST server listening")
			if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		})
		g.Go(func() error {
			<-ctx.Done()
			shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			return srv.Shutdown(shutCtx)
		})
	}

	err = g.Wait()
	log.Info().Msg("stopped")
	return err
}
