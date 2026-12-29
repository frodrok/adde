package postgres

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/frodrok/adde/internal/chain"
	"github.com/frodrok/adde/internal/ingest"
	"github.com/frodrok/adde/internal/model"
	"github.com/jackc/pgx/v5/pgxpool"
)

var testKey = chain.Key("a-key-that-is-only-used-in-tests-1234")

var schema = []model.ColumnDef{
	{Name: "user_name", Type: "text"},
	{Name: "amount", Type: "numeric", Nullable: true},
	{Name: "at", Type: "timestamptz", Nullable: true},
	{Name: "extra", Type: "jsonb", Nullable: true},
}

// newStore uses a schema of its own, which is removed after the test.
func newStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("ADDE_TEST_DSN")
	if dsn == "" {
		t.Skip("ADDE_TEST_DSN is not set")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := "test_" + strings.ToLower(rand.Text())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	s, err := New(ctx, dsn+sep+"search_path="+name, testKey)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.Close()
		_, _ = admin.Exec(ctx, "DROP SCHEMA "+name+" CASCADE")
		admin.Close()
	})
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpsertSchema(ctx, "audit_log", schema, "test"); err != nil {
		t.Fatal(err)
	}
	return s
}

func event(user string) model.Event {
	return model.Event{Table: "audit_log", SchemaVersion: 1, Data: map[string]any{
		"user_name": user, "amount": json.Number("12345678901234567890.10"),
		"at": "2026-12-29T10:00:00+01:00", "extra": map[string]any{"a": []any{true, nil}},
	}}
}

func add(t *testing.T, s *Store, users ...string) (last *model.Receipt) {
	t.Helper()
	for _, u := range users {
		r, err := s.Append(context.Background(), event(u), model.Source{Kind: "rest", System: "test"})
		if err != nil {
			t.Fatal(err)
		}
		last = r
	}
	return last
}

func verify(t *testing.T, s *Store, checkpoint *model.Receipt) *Verification {
	t.Helper()
	v, err := s.Verify(context.Background(), checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestVerifyFindsTampering(t *testing.T) {
	tests := []struct {
		name, sql string
		seq       int64
	}{
		{"event changed", `UPDATE _ledger SET data = replace(data, 'bo', 'eva') WHERE seq = 2`, 2},
		{"sender changed", `UPDATE _ledger SET source_system = 'other' WHERE seq = 2`, 2},
		{"time changed", `UPDATE _ledger SET ingested_at = ingested_at - interval '1 day' WHERE seq = 2`, 2},
		{"event removed", `DELETE FROM audit_log WHERE _seq = 2; DELETE FROM _ledger WHERE seq = 2`, 2},
		{"last event removed", `DELETE FROM audit_log WHERE _seq = 3; DELETE FROM _ledger WHERE seq = 3`, 3},
		{"checksums recomputed without the key", `UPDATE _ledger SET data = replace(data, 'carin', 'eva'), hash = sha256(data::bytea) WHERE seq = 3;
			UPDATE _chain_head SET hash = (SELECT hash FROM _ledger WHERE seq = 3)`, 3},
		{"row changed in the table", `UPDATE audit_log SET user_name = 'eva' WHERE _seq = 2`, 2},
		{"row removed from the table", `DELETE FROM audit_log WHERE _seq = 2`, 2},
		{"column removed", `ALTER TABLE audit_log DROP COLUMN user_name`, 0},
		{"table removed", `DROP TABLE audit_log`, 0},
		{"schema removed", `DELETE FROM _schema_definitions`, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newStore(t)
			add(t, s, "anna", "bo", "carin")
			if v := verify(t, s, nil); !v.OK || v.Events != 3 {
				t.Fatalf("untouched log: %+v", v)
			}
			if _, err := s.pool.Exec(context.Background(), tt.sql); err != nil {
				t.Fatal(err)
			}
			if v := verify(t, s, nil); v.OK || v.Seq != tt.seq {
				t.Fatalf("want a problem at %d, got %+v", tt.seq, v)
			}
		})
	}
}

func TestCheckpointFindsRemovedEnd(t *testing.T) {
	s := newStore(t)
	add(t, s, "anna")
	second := add(t, s, "bo")
	// Someone who also rewinds the head leaves a chain that looks complete.
	if _, err := s.pool.Exec(context.Background(), `
		DELETE FROM audit_log WHERE _seq = 2; DELETE FROM _ledger WHERE seq = 2;
		UPDATE _chain_head SET seq = 1, hash = (SELECT hash FROM _ledger WHERE seq = 1)`); err != nil {
		t.Fatal(err)
	}
	if v := verify(t, s, nil); !v.OK {
		t.Fatalf("expected the shorter chain to be consistent: %+v", v)
	}
	if v := verify(t, s, second); v.OK {
		t.Fatal("the checkpoint should reveal the missing event")
	}
	add(t, s, "eva") // a replacement
	if v := verify(t, s, second); v.OK || v.Seq != 2 {
		t.Fatalf("the checkpoint should reveal the replacement: %+v", v)
	}
}

func TestConcurrentWritersKeepOneChain(t *testing.T) {
	s := newStore(t)
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			if _, err := s.Append(context.Background(), event(fmt.Sprint(i)), model.Source{Kind: "rest"}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if v := verify(t, s, nil); !v.OK || v.Events != 40 {
		t.Fatalf("%+v", v)
	}
}

func TestRedeliveryIsStoredOnce(t *testing.T) {
	s := newStore(t)
	src := model.Source{Kind: "kafka", Origin: "events/0/7@1"}
	var receipts []model.Receipt
	for range 2 {
		r, err := s.Append(context.Background(), event("anna"), src)
		if err != nil {
			t.Fatal(err)
		}
		receipts = append(receipts, *r)
	}
	if receipts[0] != receipts[1] || verify(t, s, nil).Events != 1 {
		t.Fatalf("stored twice: %+v", receipts)
	}
}

func TestRejectedEventsLeaveNoTrace(t *testing.T) {
	s := newStore(t)
	for name, change := range map[string]func(*model.Event){
		"unknown table": func(e *model.Event) { e.Table = "nope" },
		"old schema":    func(e *model.Event) { e.SchemaVersion = 9 },
		"missing field": func(e *model.Event) { delete(e.Data, "user_name") },
		"unknown field": func(e *model.Event) { e.Data["surprise"] = 1 },
		"not a number":  func(e *model.Event) { e.Data["amount"] = "secret" },
		"relative time": func(e *model.Event) { e.Data["at"] = "now" },
		"zero byte":     func(e *model.Event) { e.Data["user_name"] = "a\x00b" },
	} {
		t.Run(name, func(t *testing.T) {
			ev := event("anna")
			change(&ev)
			_, err := s.Append(context.Background(), ev, model.Source{Kind: "rest"})
			if !ingest.Rejected(err) {
				t.Fatalf("want a rejection, got %v", err)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Fatalf("the error quotes the value: %v", err)
			}
		})
	}
	if v := verify(t, s, nil); !v.OK || v.Events != 0 {
		t.Fatalf("%+v", v)
	}
}

func TestSchemaChangeKeepsTheLog(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	add(t, s, "anna", "bo")

	if _, err := s.UpsertSchema(ctx, "audit_log", []model.ColumnDef{{Name: "user_name", Type: "int"}}, "test"); !ingest.Rejected(err) {
		t.Fatalf("names are not numbers, got %v", err)
	}
	smaller := []model.ColumnDef{{Name: "user_name", Type: "text"}, {Name: "ticket", Type: "text", Nullable: true}}
	sv, err := s.UpsertSchema(ctx, "audit_log", smaller, "test")
	if err != nil || sv.Version != 2 {
		t.Fatalf("%+v %v", sv, err)
	}
	if v := verify(t, s, nil); !v.OK || v.Events != 2 {
		t.Fatalf("%+v", v)
	}
	if err := s.DeleteSchema(ctx, "audit_log"); !errors.Is(err, ErrHasEvents) {
		t.Fatalf("deleted a table with events: %v", err)
	}
	for _, bad := range []model.ColumnDef{{Name: `x" int); DROP TABLE _ledger; --`, Type: "text"}, {Name: "x", Type: "text); DROP TABLE _ledger; --"}, {Name: "_seq", Type: "int"}} {
		if _, err := s.UpsertSchema(ctx, "other", []model.ColumnDef{bad}, "test"); !ingest.Rejected(err) {
			t.Fatalf("accepted %+v: %v", bad, err)
		}
	}
}
