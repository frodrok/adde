package postgres

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/frodrok/adde/internal/chain"
	"github.com/frodrok/adde/internal/ingest"
	"github.com/frodrok/adde/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Verification is the result of checking the whole log.
type Verification struct {
	OK      bool          `json:"ok"`
	Events  int64         `json:"events"` // events checked before any problem
	Head    model.Receipt `json:"head"`
	Problem string        `json:"problem,omitempty"`
	Seq     int64         `json:"problem_seq,omitempty"`
}

// Head returns the end of the chain. Saved somewhere else, it is a checkpoint
// that later proves nothing before it was removed or replaced.
func (s *Store) Head(ctx context.Context) (model.Receipt, error) {
	var r model.Receipt
	err := s.pool.QueryRow(ctx, `SELECT seq, encode(hash, 'hex') FROM _chain_head`).Scan(&r.Seq, &r.Hash)
	return r, err
}

// Verify recomputes every checksum and compares the user tables with the
// ledger. With a checkpoint, that event must still be there with that checksum.
func (s *Store) Verify(ctx context.Context, checkpoint *model.Receipt) (*Verification, error) {
	v := &Verification{}
	// One snapshot, so events arriving meanwhile cause no false alarms.
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var err error
		v.Seq, v.Problem, err = s.verifyChain(ctx, tx, checkpoint, v)
		if err != nil || v.Problem != "" {
			return err
		}
		v.Seq, v.Problem, err = verifyTables(ctx, tx)
		return err
	})
	// A broken table can abort the transaction, but the finding still stands.
	if err != nil && !(v.Problem != "" && errors.Is(err, pgx.ErrTxCommitRollback)) {
		return nil, err
	}
	v.OK = v.Problem == ""
	return v, nil
}

func (s *Store) verifyChain(ctx context.Context, tx pgx.Tx, checkpoint *model.Receipt, v *Verification) (int64, string, error) {
	rows, err := tx.Query(ctx, `
		SELECT seq, table_name, schema_version, source, source_system, COALESCE(origin, ''), ingested_at, data, prev_hash, hash
		FROM _ledger ORDER BY seq`)
	if err != nil {
		return 0, "", err
	}
	defer rows.Close()

	prev := chain.Genesis()
	for rows.Next() {
		var e chain.Entry
		var hash []byte
		if err := rows.Scan(&e.Seq, &e.Table, &e.SchemaVersion, &e.Source, &e.SourceSystem, &e.Origin, &e.IngestedAt, &e.Data, &e.Prev, &hash); err != nil {
			return 0, "", err
		}
		want := v.Events + 1
		switch {
		case e.Seq != want:
			return want, "event is missing", nil
		case !bytes.Equal(e.Prev, prev):
			return e.Seq, "event does not link to the one before it", nil
		case !bytes.Equal(s.key.Sum(e), hash):
			return e.Seq, "event was changed, or was written with another key", nil
		case checkpoint != nil && e.Seq == checkpoint.Seq && hex.EncodeToString(hash) != strings.ToLower(checkpoint.Hash):
			return e.Seq, "event does not match the checkpoint", nil
		}
		prev = hash
		v.Events = e.Seq
		v.Head = model.Receipt{Seq: e.Seq, Hash: hex.EncodeToString(hash)}
	}
	if err := rows.Err(); err != nil {
		return 0, "", err
	}
	if checkpoint != nil && checkpoint.Seq > v.Events {
		return v.Events + 1, "events up to the checkpoint are missing", nil
	}

	var seq int64
	var hash []byte
	err = tx.QueryRow(ctx, `SELECT seq, hash FROM _chain_head`).Scan(&seq, &hash)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && (seq != v.Events || !bytes.Equal(hash, prev))) {
		return v.Events + 1, "the end of the chain does not match the last event", nil
	}
	return 0, "", err
}

// verifyTables finds rows in the user tables that differ from the ledger.
func verifyTables(ctx context.Context, tx pgx.Tx) (int64, string, error) {
	rows, err := tx.Query(ctx, `SELECT table_name FROM _ledger UNION SELECT table_name FROM _schema_definitions ORDER BY 1`)
	if err != nil {
		return 0, "", err
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, "", err
	}
	for _, table := range tables {
		sv, err := currentSchema(ctx, tx, table)
		if errors.Is(err, ingest.ErrUnknownTable) {
			return 0, fmt.Sprintf("the schema of table %q is missing", table), nil
		}
		if err != nil {
			return 0, "", err
		}
		// The definitions are not part of the chain, so do not trust them in SQL.
		if err := model.CheckSchema(table, sv.Columns); err != nil {
			return 0, fmt.Sprintf("the schema of table %q was changed: %v", table, err), nil
		}
		expected := []string{"l.seq", "l.ingested_at", "l.source", "l.source_system", "l.schema_version"}
		actual := []string{"t._seq", "t._ingested_at", "t._source", "t._source_system", "t._schema_version"}
		for _, c := range sv.Columns {
			expected = append(expected, valueSQL(c))
			actual = append(actual, "t."+ident(c.Name))
		}
		var seq int64
		err = tx.QueryRow(ctx, fmt.Sprintf(`
			SELECT COALESCE(l.seq, t._seq)
			FROM (SELECT * FROM _ledger WHERE table_name = $1) l
			FULL JOIN %s t ON t._seq = l.seq
			WHERE (%s) IS DISTINCT FROM (%s)
			ORDER BY 1 LIMIT 1`, ident(table), strings.Join(expected, ", "), strings.Join(actual, ", ")), table).Scan(&seq)
		if err == nil {
			return seq, fmt.Sprintf("row in table %q does not match the event", table), nil
		}
		var pg *pgconn.PgError
		if errors.As(err, &pg) && (strings.HasPrefix(pg.Code, "42") || strings.HasPrefix(pg.Code, "22")) {
			return 0, fmt.Sprintf("table %q is missing or its columns were changed", table), nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return 0, "", fmt.Errorf("comparing table %s: %w", table, err)
		}
	}
	return 0, "", nil
}
