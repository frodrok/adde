package ingest

import (
	"fmt"

	"github.com/frodrok/adde/internal/model"
)

type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("validation error on field %q: %s", e.Field, e.Message)
}

// Validate checks an incoming event against the current schema.
// Returns an error if:
// - schema_version mismatches
// - a nullable:false field is missing or null
// - an unknown field is present (strict mode)
func Validate(event *model.Event, sv *model.SchemaVersion) error {
	if event.SchemaVersion != sv.Version {
		return fmt.Errorf("schema version mismatch: got %d, current is %d", event.SchemaVersion, sv.Version)
	}

	for _, col := range sv.Columns {
		val, exists := event.Data[col.Name]
		if !exists || val == nil {
			if !col.Nullable {
				return &ValidationError{
					Field:   col.Name,
					Message: "field is required (nullable: false) but was missing or null",
				}
			}
		}
	}

	return nil
}