package model

import "time"

// ColumnDef defines a single column in a table schema.
type ColumnDef struct {
	Name          string `json:"name"`
	Type          string `json:"type"`           // postgres type: text, uuid, int, timestamptz, etc.
	Nullable      bool   `json:"nullable"`
	GraphRole     string `json:"graph_role,omitempty"`     // "user", "entity", "system", or ""
	GraphIdentity bool   `json:"graph_identity,omitempty"` // true = used for MERGE in FalkorDB
	EntityType    string `json:"entity_type,omitempty"`    // required when graph_role = "entity"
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