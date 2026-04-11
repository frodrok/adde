package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/frodrok/adde/internal/auth"
	"github.com/frodrok/adde/internal/config"
	"github.com/frodrok/adde/internal/ingest/rest"
	"github.com/frodrok/adde/internal/storage/postgres"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	log.Logger = zerolog.New(os.Stdout).With().Timestamp().Logger()

	cfgPath := "config.yaml"
	if v := os.Getenv("ADDE_CONFIG"); v != "" {
		cfgPath = v
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		log.Fatal().Err(err).Msg("loading config")
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Storage
	var store *postgres.Store
	switch cfg.Storage.Backend {
	case "postgres":
		store, err = postgres.New(ctx, cfg.Storage.Postgres.DSN)
		if err != nil {
			log.Fatal().Err(err).Msg("connecting to postgres")
		}
		if err := store.Migrate(ctx); err != nil {
			log.Fatal().Err(err).Msg("running migrations")
		}
		log.Info().Msg("postgres storage ready")
	case "falkordb":
		log.Fatal().Msg("falkordb backend not yet implemented")
	default:
		log.Fatal().Str("backend", cfg.Storage.Backend).Msg("unknown storage backend")
	}

	// Auth
	authSvc := auth.NewService(store, cfg.Auth.AdminKey)

	// REST server
	if cfg.Ingest.REST.Enabled {
		handler := rest.NewHandler(store, authSvc, log.Logger)
		addr := fmt.Sprintf(":%d", cfg.Ingest.REST.Port)
		srv := &http.Server{
			Addr:         addr,
			Handler:      handler.Router(),
			ReadTimeout:  10 * time.Second,
			WriteTimeout: 10 * time.Second,
		}

		go func() {
			log.Info().Str("addr", addr).Msg("REST server listening")
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatal().Err(err).Msg("REST server error")
			}
		}()

		<-ctx.Done()
		log.Info().Msg("shutting down")

		shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutCancel()
		srv.Shutdown(shutCtx)
	} else {
		<-ctx.Done()
	}
}