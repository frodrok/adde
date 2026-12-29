package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/frodrok/adde/internal/chain"
	"github.com/frodrok/adde/internal/ingest"
	"github.com/frodrok/adde/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ErrHasEvents means a table cannot be deleted because it has been used.
var ErrHasEvents = errors.New("the table has events and cannot be deleted")

func ident(name string) string { return pgx.Identifier{name}.Sanitize() }

// valueSQL reads a column's value from the stored event. Inserting, rebuilding
// and verifying all use it, so they always agree on what a value should be.
func valueSQL(c model.ColumnDef) string {
	// Names are checked by model.CheckSchema, so quoting them is safe.
	if c.Type == "jsonb" {
		return fmt.Sprintf("NULLIF(l.data::jsonb -> '%s', 'null'::jsonb)", c.Name)
	}
	value := fmt.Sprintf("l.data::jsonb ->> '%s'", c.Name)
	if c.Type == "date" || c.Type == "timestamptz" {
		// Postgres also accepts words like 'now', which would mean something
		// else each time. Those become '', which it refuses.
		value = fmt.Sprintf(`CASE WHEN %[1]s !~ '^\d{4}-\d\d-\d\d' THEN '' ELSE %[1]s END`, "("+value+")")
	}
	return fmt.Sprintf("(%s)::%s", value, c.Type)
}

// copySQL fills a user table from the ledger.
func copySQL(table string, cols []model.ColumnDef, where string) string {
	names := []string{"_seq", "_ingested_at", "_source", "_source_system", "_schema_version"}
	values := []string{"l.seq", "l.ingested_at", "l.source", "l.source_system", "l.schema_version"}
	for _, c := range cols {
		names = append(names, ident(c.Name))
		values = append(values, valueSQL(c))
	}
	return fmt.Sprintf("INSERT INTO %s (%s) SELECT %s FROM _ledger l WHERE %s",
		ident(table), strings.Join(names, ", "), strings.Join(values, ", "), where)
}

// lockChain makes writers take turns, so every entry gets the right previous
// checksum. It returns the end of the chain.
func lockChain(ctx context.Context, tx pgx.Tx) (seq int64, hash []byte, err error) {
	err = tx.QueryRow(ctx, `SELECT seq, hash FROM _chain_head FOR UPDATE`).Scan(&seq, &hash)
	if err != nil {
		return 0, nil, fmt.Errorf("reading the end of the chain: %w", err)
	}
	return seq, hash, nil
}

// Append validates an event and adds it to the end of the chain. An event whose
// origin is already stored is skipped, so redelivery is harmless.
func (s *Store) Append(ctx context.Context, ev model.Event, src model.Source) (*model.Receipt, error) {
	var receipt *model.Receipt
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		seq, prev, err := lockChain(ctx, tx)
		if err != nil {
			return err
		}
		if src.Origin != "" {
			var r model.Receipt
			err := tx.QueryRow(ctx, `SELECT seq, encode(hash, 'hex') FROM _ledger WHERE origin = $1`, src.Origin).Scan(&r.Seq, &r.Hash)
			if err == nil {
				receipt = &r
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		sv, err := currentSchema(ctx, tx, ev.Table)
		if err != nil {
			return err
		}
		if err := ingest.Validate(&ev, sv); err != nil {
			return err
		}
		data, err := json.Marshal(ev.Data)
		if err != nil {
			return err
		}

		e := chain.Entry{
			Seq: seq + 1, Prev: prev, Table: ev.Table, SchemaVersion: sv.Version,
			Source: src.Kind, SourceSystem: src.System, Origin: src.Origin,
			IngestedAt: time.Now().UTC().Truncate(time.Microsecond), // Postgres' precision
			Data:       string(data),
		}
		hash := s.key.Sum(e)
		if _, err := tx.Exec(ctx, `
			INSERT INTO _ledger (seq, table_name, schema_version, source, source_system, origin, ingested_at, data, prev_hash, hash)
			VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), $7, $8, $9, $10)`,
			e.Seq, e.Table, e.SchemaVersion, e.Source, e.SourceSystem, e.Origin, e.IngestedAt, e.Data, e.Prev, hash); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, copySQL(ev.Table, sv.Columns, "l.seq = $1"), e.Seq); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE _chain_head SET seq = $1, hash = $2`, e.Seq, hash); err != nil {
			return err
		}
		receipt = &model.Receipt{Seq: e.Seq, Hash: hex.EncodeToString(hash)}
		return nil
	})
	if err != nil {
		return nil, rejectBadValues(err)
	}
	return receipt, nil
}

// rejectBadValues turns "this value does not fit the column" into a rejection.
// The database's own message is left out, because it can quote the value.
func rejectBadValues(err error) error {
	var pg *pgconn.PgError
	if errors.As(err, &pg) && strings.HasPrefix(pg.Code, "22") {
		return &ingest.InvalidEventError{Reason: fmt.Sprintf("a value does not fit its column type (SQLSTATE %s)", pg.Code)}
	}
	return err
}

// UpsertSchema stores a new schema version and rebuilds the table from the
// ledger, so old events get the new columns and types too.
func (s *Store) UpsertSchema(ctx context.Context, table string, cols []model.ColumnDef, changedBy string) (*model.SchemaVersion, error) {
	if err := model.CheckSchema(table, cols); err != nil {
		return nil, &ingest.InvalidEventError{Reason: err.Error()}
	}
	sv := &model.SchemaVersion{TableName: table, Version: 1, Columns: cols, ChangedAt: time.Now().UTC(), ChangedBy: changedBy}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, _, err := lockChain(ctx, tx); err != nil {
			return err
		}
		current, err := currentSchema(ctx, tx, table)
		if err != nil && !errors.Is(err, ingest.ErrUnknownTable) {
			return err
		}
		if current != nil {
			sv.Version = current.Version + 1
			if _, err := tx.Exec(ctx, "DROP TABLE "+ident(table)); err != nil {
				return err
			}
		}

		defs := []string{
			`_seq BIGINT PRIMARY KEY REFERENCES _ledger (seq)`, `_ingested_at TIMESTAMPTZ NOT NULL`,
			`_source TEXT NOT NULL`, `_source_system TEXT NOT NULL`, `_schema_version INT NOT NULL`,
		}
		for _, c := range cols {
			def := ident(c.Name) + " " + c.Type
			if !c.Nullable {
				def += " NOT NULL"
			}
			defs = append(defs, def)
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (%s)", ident(table), strings.Join(defs, ", "))); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, copySQL(table, cols, "l.table_name = $1"), table); err != nil {
			var pg *pgconn.PgError
			if errors.As(err, &pg) && (strings.HasPrefix(pg.Code, "22") || pg.Code == "23502") {
				return &ingest.InvalidEventError{Reason: fmt.Sprintf("existing events do not fit the new schema (SQLSTATE %s)", pg.Code)}
			}
			return err
		}
		colJSON, err := json.Marshal(cols)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO _schema_definitions (table_name, version, columns, changed_at, changed_by)
			VALUES ($1, $2, $3, $4, $5)`, table, sv.Version, colJSON, sv.ChangedAt, changedBy)
		return err
	})
	if err != nil {
		return nil, err
	}
	return sv, nil
}

// DeleteSchema removes a table that has never received an event.
func (s *Store) DeleteSchema(ctx context.Context, table string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, _, err := lockChain(ctx, tx); err != nil {
			return err
		}
		if _, err := currentSchema(ctx, tx, table); err != nil {
			return err
		}
		var used bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM _ledger WHERE table_name = $1)`, table).Scan(&used); err != nil {
			return err
		}
		if used {
			return ErrHasEvents
		}
		if _, err := tx.Exec(ctx, "DROP TABLE "+ident(table)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM _schema_definitions WHERE table_name = $1`, table)
		return err
	})
}
