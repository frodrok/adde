package model

import (
	"fmt"
	"regexp"
	"time"
)

var namePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

// columnTypes are the Postgres types a column can have.
var columnTypes = map[string]bool{
	"text": true, "uuid": true, "smallint": true, "int": true, "integer": true,
	"bigint": true, "numeric": true, "double precision": true, "boolean": true,
	"date": true, "timestamptz": true, "jsonb": true, "inet": true,
}

// CheckSchema rejects names and types that are unsafe to use in SQL. Names
// cannot start with an underscore, which is reserved for Adde's own tables.
func CheckSchema(table string, cols []ColumnDef) error {
	if !namePattern.MatchString(table) {
		return fmt.Errorf("table name %q must be lowercase letters, digits and underscores", table)
	}
	if len(cols) == 0 {
		return fmt.Errorf("a table needs at least one column")
	}
	seen := map[string]bool{}
	for _, c := range cols {
		if !namePattern.MatchString(c.Name) {
			return fmt.Errorf("column name %q must be lowercase letters, digits and underscores", c.Name)
		}
		if seen[c.Name] {
			return fmt.Errorf("column %q is listed twice", c.Name)
		}
		seen[c.Name] = true
		if !columnTypes[c.Type] {
			return fmt.Errorf("column %q has unsupported type %q", c.Name, c.Type)
		}
	}
	return nil
}

// ColumnDef defines a single column in a table schema.
type ColumnDef struct {
	Name          string `json:"name"`
	Type          string `json:"type"` // postgres type: text, uuid, int, timestamptz, etc.
	Nullable      bool   `json:"nullable"`
	GraphRole     string `json:"graph_role,omitempty"` // "user", "entity", "system", or ""
	GraphIdentity bool   `json:"graph_identity,omitempty"`
	EntityType    string `json:"entity_type,omitempty"` // required when graph_role = "entity"
}

// SchemaVersion is one immutable version of a table's schema.
type SchemaVersion struct {
	TableName string      `json:"table_name"`
	Version   int         `json:"version"`
	Columns   []ColumnDef `json:"columns"`
	ChangedAt time.Time   `json:"changed_at"`
	ChangedBy string      `json:"changed_by"` // system-name of the API key used
}

// CreateTableRequest is the payload for POST /api/data-model/{table}.
type CreateTableRequest struct {
	Columns []ColumnDefInput `json:"columns"`
}

// ColumnDefInput is how columns arrive in the API payload.
// The column name is the key, type is the value, with optional metadata.
// Example: [{"user_name": "text", "nullable": false, "graph_role": "user", "graph_identity": true}]
type ColumnDefInput map[string]interface{}

// Event is an inbound audit event.
type Event struct {
	Table         string                 `json:"table"`
	SchemaVersion int                    `json:"schema_version"`
	Data          map[string]interface{} `json:"data"`
}

// Source says where an event came from.
type Source struct {
	Kind   string // "rest" or "kafka"
	System string // the API key's system, or what a Kafka producer claims to be
	Origin string // unique position in the source, "" when there is none
}

// Receipt identifies a stored event in the chain.
type Receipt struct {
	Seq  int64  `json:"seq"`
	Hash string `json:"hash"`
}
