package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/frodrok/adde/internal/auth"
	"github.com/frodrok/adde/internal/chain"
	"github.com/frodrok/adde/internal/ingest"
	"github.com/frodrok/adde/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
	key  chain.Key
}

func New(ctx context.Context, dsn string, key chain.Key) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parsing postgres dsn: %w", err)
	}
	// Timestamps without an offset must mean the same thing when an event is
	// stored and when it is verified.
	cfg.ConnConfig.RuntimeParams["timezone"] = "UTC"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connecting to postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("pinging postgres: %w", err)
	}
	return &Store{pool: pool, key: key}, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Migrate(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS _schema_definitions (
			id          BIGSERIAL PRIMARY KEY,
			table_name  TEXT NOT NULL,
			version     INT  NOT NULL,
			columns     JSONB NOT NULL,
			changed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
			changed_by  TEXT NOT NULL,
			UNIQUE (table_name, version)
		);

		CREATE TABLE IF NOT EXISTS _api_keys (
			system_name TEXT PRIMARY KEY,
			hash        TEXT NOT NULL UNIQUE,
			created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
		);

		-- Every event, exactly as it was received. The tables users define are
		-- copies for querying, built from this one.
		CREATE TABLE IF NOT EXISTS _ledger (
			seq            BIGINT PRIMARY KEY,
			table_name     TEXT NOT NULL,
			schema_version INT  NOT NULL,
			source         TEXT NOT NULL,
			source_system  TEXT NOT NULL,
			origin         TEXT UNIQUE,
			ingested_at    TIMESTAMPTZ NOT NULL,
			data           TEXT NOT NULL,
			prev_hash      BYTEA NOT NULL,
			hash           BYTEA NOT NULL
		);
		CREATE INDEX IF NOT EXISTS _ledger_table ON _ledger (table_name, seq);

		CREATE TABLE IF NOT EXISTS _chain_head (
			only_row BOOLEAN PRIMARY KEY DEFAULT true CHECK (only_row),
			seq      BIGINT NOT NULL,
			hash     BYTEA NOT NULL
		);
		INSERT INTO _chain_head (seq, hash)
		SELECT 0, decode(repeat('00', 32), 'hex')
		WHERE NOT EXISTS (SELECT 1 FROM _ledger)
		ON CONFLICT DO NOTHING;
	`)
	return err
}

// --- Schema ---

func (s *Store) GetCurrentSchema(ctx context.Context, tableName string) (*model.SchemaVersion, error) {
	return currentSchema(ctx, s.pool, tableName)
}

// currentSchema returns ingest.ErrUnknownTable when the table has no schema.
func currentSchema(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, tableName string) (*model.SchemaVersion, error) {
	var sv model.SchemaVersion
	var colJSON []byte
	err := q.QueryRow(ctx, `
		SELECT table_name, version, columns, changed_at, changed_by
		FROM _schema_definitions
		WHERE table_name = $1
		ORDER BY version DESC
		LIMIT 1
	`, tableName).Scan(&sv.TableName, &sv.Version, &colJSON, &sv.ChangedAt, &sv.ChangedBy)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ingest.ErrUnknownTable
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(colJSON, &sv.Columns); err != nil {
		return nil, err
	}
	return &sv, nil
}

func (s *Store) ListSchemas(ctx context.Context) ([]model.SchemaVersion, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT ON (table_name) table_name, version, columns, changed_at, changed_by
		FROM _schema_definitions
		ORDER BY table_name, version DESC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var schemas []model.SchemaVersion
	for rows.Next() {
		var sv model.SchemaVersion
		var colJSON []byte
		if err := rows.Scan(&sv.TableName, &sv.Version, &colJSON, &sv.ChangedAt, &sv.ChangedBy); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(colJSON, &sv.Columns); err != nil {
			return nil, err
		}
		schemas = append(schemas, sv)
	}
	return schemas, rows.Err()
}

// --- Auth key store ---

func (s *Store) SaveKey(ctx context.Context, k auth.Key) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO _api_keys (system_name, hash, created_at)
		VALUES ($1, $2, $3)
		ON CONFLICT (system_name) DO UPDATE SET hash = $2, created_at = $3
	`, k.SystemName, k.Hash, k.CreatedAt)
	return err
}

func (s *Store) GetKeyByHash(ctx context.Context, hash string) (*auth.Key, error) {
	row := s.pool.QueryRow(ctx, `SELECT system_name, hash, created_at FROM _api_keys WHERE hash = $1`, hash)
	var k auth.Key
	if err := row.Scan(&k.SystemName, &k.Hash, &k.CreatedAt); err != nil {
		return nil, err
	}
	return &k, nil
}

func (s *Store) ListKeys(ctx context.Context) ([]auth.Key, error) {
	rows, err := s.pool.Query(ctx, `SELECT system_name, created_at FROM _api_keys ORDER BY created_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []auth.Key
	for rows.Next() {
		var k auth.Key
		if err := rows.Scan(&k.SystemName, &k.CreatedAt); err != nil {
			return nil, err
		}
		keys = append(keys, k)
	}
	return keys, rows.Err()
}

func (s *Store) DeleteKey(ctx context.Context, systemName string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM _api_keys WHERE system_name = $1`, systemName)
	return err
}
