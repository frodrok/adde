package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/frodrok/adde/internal/auth"
	"github.com/frodrok/adde/internal/model"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connecting to postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("pinging postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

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
	`)
	return err
}

// --- Schema ---

func (s *Store) GetCurrentSchema(ctx context.Context, tableName string) (*model.SchemaVersion, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT table_name, version, columns, changed_at, changed_by
		FROM _schema_definitions
		WHERE table_name = $1
		ORDER BY version DESC
		LIMIT 1
	`, tableName)

	var sv model.SchemaVersion
	var colJSON []byte
	err := row.Scan(&sv.TableName, &sv.Version, &colJSON, &sv.ChangedAt, &sv.ChangedBy)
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
	return schemas, nil
}

func (s *Store) UpsertSchema(ctx context.Context, tableName string, cols []model.ColumnDef, changedBy string) (*model.SchemaVersion, error) {
	current, err := s.GetCurrentSchema(ctx, tableName)
	if err != nil && !isNotFound(err) {
		return nil, err
	}

	newVersion := 1
	if current != nil {
		newVersion = current.Version + 1
		if err := s.diffAndAlter(ctx, tableName, current.Columns, cols); err != nil {
			return nil, fmt.Errorf("altering table: %w", err)
		}
	} else {
		if err := s.createTable(ctx, tableName, cols); err != nil {
			return nil, fmt.Errorf("creating table: %w", err)
		}
	}

	colJSON, _ := json.Marshal(cols)
	sv := model.SchemaVersion{
		TableName: tableName,
		Version:   newVersion,
		Columns:   cols,
		ChangedAt: time.Now().UTC(),
		ChangedBy: changedBy,
	}

	_, err = s.pool.Exec(ctx, `
		INSERT INTO _schema_definitions (table_name, version, columns, changed_at, changed_by)
		VALUES ($1, $2, $3, $4, $5)
	`, sv.TableName, sv.Version, colJSON, sv.ChangedAt, sv.ChangedBy)
	if err != nil {
		return nil, err
	}

	return &sv, nil
}

func (s *Store) DeleteSchema(ctx context.Context, tableName string) error {
	_, err := s.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %q`, tableName))
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `DELETE FROM _schema_definitions WHERE table_name = $1`, tableName)
	return err
}

func (s *Store) createTable(ctx context.Context, tableName string, cols []model.ColumnDef) error {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %q (", tableName))
	sb.WriteString(`"_ingested_at" TIMESTAMPTZ NOT NULL DEFAULT now(),`)
	sb.WriteString(`"_source" TEXT NOT NULL,`)
	sb.WriteString(`"_source_system" TEXT NOT NULL,`)
	sb.WriteString(`"_schema_version" INT NOT NULL,`)

	for i, col := range cols {
		nullStr := "NOT NULL"
		if col.Nullable {
			nullStr = "NULL"
		}
		sb.WriteString(fmt.Sprintf(`%q %s %s`, col.Name, col.Type, nullStr))
		if i < len(cols)-1 {
			sb.WriteString(", ")
		}
	}
	sb.WriteString(")")
	_, err := s.pool.Exec(ctx, sb.String())
	return err
}

func (s *Store) diffAndAlter(ctx context.Context, tableName string, old, new []model.ColumnDef) error {
	oldMap := make(map[string]model.ColumnDef)
	for _, c := range old {
		oldMap[c.Name] = c
	}
	newMap := make(map[string]model.ColumnDef)
	for _, c := range new {
		newMap[c.Name] = c
	}

	// Add new columns
	for _, c := range new {
		if _, exists := oldMap[c.Name]; !exists {
			null := "NOT NULL"
			if c.Nullable {
				null = "NULL"
			}
			_, err := s.pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE %q ADD COLUMN %q %s %s`, tableName, c.Name, c.Type, null))
			if err != nil {
				return err
			}
		}
	}

	// Drop removed columns
	for _, c := range old {
		if _, exists := newMap[c.Name]; !exists {
			_, err := s.pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE %q DROP COLUMN %q`, tableName, c.Name))
			if err != nil {
				return err
			}
		}
	}

	// Type changes
	for _, c := range new {
		if o, exists := oldMap[c.Name]; exists && o.Type != c.Type {
			_, err := s.pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE %q ALTER COLUMN %q TYPE %s USING %q::%s`, tableName, c.Name, c.Type, c.Name, c.Type))
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// --- Events ---

func (s *Store) InsertEvent(ctx context.Context, tableName string, sv *model.SchemaVersion, data map[string]interface{}, source, sourceSystem string) error {
	cols := []string{"_ingested_at", "_source", "_source_system", "_schema_version"}
	vals := []interface{}{time.Now().UTC(), source, sourceSystem, sv.Version}

	for _, col := range sv.Columns {
		cols = append(cols, col.Name)
		vals = append(vals, data[col.Name])
	}

	placeholders := make([]string, len(vals))
	for i := range vals {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}

	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = fmt.Sprintf("%q", c)
	}

	query := fmt.Sprintf(`INSERT INTO %q (%s) VALUES (%s)`,
		tableName,
		strings.Join(quotedCols, ", "),
		strings.Join(placeholders, ", "),
	)

	_, err := s.pool.Exec(ctx, query, vals...)
	return err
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
	return keys, nil
}

func (s *Store) DeleteKey(ctx context.Context, systemName string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM _api_keys WHERE system_name = $1`, systemName)
	return err
}

func isNotFound(err error) bool {
	return err != nil && err.Error() == "no rows in result set"
}