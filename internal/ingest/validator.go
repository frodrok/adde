package ingest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/frodrok/adde/internal/model"
)

// Decode parses an event. Numbers keep their exact digits.
func Decode(b []byte) (model.Event, error) {
	var ev model.Event
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&ev); err != nil {
		return ev, &InvalidEventError{"invalid JSON"}
	}
	if _, err := dec.Token(); err != io.EOF {
		return ev, &InvalidEventError{"invalid JSON: more than one value"}
	}
	return ev, nil
}

var timeLayouts = map[string]string{"timestamptz": time.RFC3339, "date": time.DateOnly}

// Validate checks an event against the current schema. It rejects another
// schema version, missing required fields and unknown fields.
func Validate(event *model.Event, sv *model.SchemaVersion) error {
	if event.SchemaVersion != sv.Version {
		return &InvalidEventError{fmt.Sprintf("schema version mismatch: got %d, current is %d", event.SchemaVersion, sv.Version)}
	}
	known := make(map[string]bool, len(sv.Columns))
	for _, col := range sv.Columns {
		known[col.Name] = true
		value := event.Data[col.Name]
		if value == nil {
			if !col.Nullable {
				return &InvalidEventError{fmt.Sprintf("field %q is required", col.Name)}
			}
			continue
		}
		if layout := timeLayouts[col.Type]; layout != "" {
			s, _ := value.(string)
			if _, err := time.Parse(layout, s); err != nil {
				return &InvalidEventError{fmt.Sprintf("field %q must look like %s", col.Name, layout)}
			}
		}
	}
	for name := range event.Data {
		if !known[name] {
			return &InvalidEventError{fmt.Sprintf("field %q is not in the schema", name)}
		}
	}
	return nil
}
