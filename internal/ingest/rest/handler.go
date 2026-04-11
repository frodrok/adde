package rest

import (
	"fmt"
	"context"
	"encoding/json"
	"net/http"

	"github.com/frodrok/adde/internal/auth"
	"github.com/frodrok/adde/internal/ingest"
	"github.com/frodrok/adde/internal/model"
	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"
)

// SchemaStore is the subset of storage needed by the REST handler.
type SchemaStore interface {
	GetCurrentSchema(ctx context.Context, tableName string) (*model.SchemaVersion, error)
	ListSchemas(ctx context.Context) ([]model.SchemaVersion, error)
	UpsertSchema(ctx context.Context, tableName string, cols []model.ColumnDef, changedBy string) (*model.SchemaVersion, error)
	DeleteSchema(ctx context.Context, tableName string) error
	InsertEvent(ctx context.Context, tableName string, sv *model.SchemaVersion, data map[string]interface{}, source, sourceSystem string) error
}

type Handler struct {
	store  SchemaStore
	auth   *auth.Service
	logger zerolog.Logger
}

func NewHandler(store SchemaStore, authSvc *auth.Service, logger zerolog.Logger) *Handler {
	return &Handler{store: store, auth: authSvc, logger: logger}
}

func (h *Handler) Router() http.Handler {
	r := chi.NewRouter()
	r.Use(h.auth.Middleware)

	// Key management (admin only)
	r.With(h.auth.AdminOnly).Put("/api/keys/mint", h.mintKey)
	r.With(h.auth.AdminOnly).Get("/api/keys", h.listKeys)
	r.With(h.auth.AdminOnly).Delete("/api/keys/{systemName}", h.deleteKey)

	// Data model
	r.Post("/api/data-model/{table}", h.upsertSchema)
	r.Get("/api/data-model/{table}", h.getSchema)
	r.Get("/api/data-model", h.listSchemas)
	r.Delete("/api/data-model/{table}", h.deleteSchema)

	// Event ingest
	r.Post("/api/events/{table}", h.ingestEvent)

	return r
}

// --- Key management ---

func (h *Handler) mintKey(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SystemName string `json:"system-name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.SystemName == "" {
		http.Error(w, "invalid payload: system-name required", http.StatusBadRequest)
		return
	}

	plaintext, err := h.auth.Mint(r.Context(), req.SystemName)
	if err != nil {
		h.logger.Error().Err(err).Msg("minting key")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusCreated, map[string]interface{}{
		"api-key":     plaintext,
		"system-name": req.SystemName,
	})
}

func (h *Handler) listKeys(w http.ResponseWriter, r *http.Request) {
	keys, err := h.auth.List(r.Context())
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, keys)
}

func (h *Handler) deleteKey(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "systemName")
	if err := h.auth.Delete(r.Context(), name); err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// --- Data model ---

func (h *Handler) upsertSchema(w http.ResponseWriter, r *http.Request) {
	tableName := chi.URLParam(r, "table")
	systemName := auth.SystemName(r.Context())

	var req model.CreateTableRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	cols, err := parseColumnInputs(req.Columns)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	sv, err := h.store.UpsertSchema(r.Context(), tableName, cols, systemName)
	if err != nil {
		h.logger.Error().Err(err).Str("table", tableName).Msg("upserting schema")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, sv)
}

func (h *Handler) getSchema(w http.ResponseWriter, r *http.Request) {
	tableName := chi.URLParam(r, "table")
	sv, err := h.store.GetCurrentSchema(r.Context(), tableName)
	if err != nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, sv)
}

func (h *Handler) listSchemas(w http.ResponseWriter, r *http.Request) {
	schemas, err := h.store.ListSchemas(r.Context())
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, schemas)
}

func (h *Handler) deleteSchema(w http.ResponseWriter, r *http.Request) {
	tableName := chi.URLParam(r, "table")
	if err := h.store.DeleteSchema(r.Context(), tableName); err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// --- Event ingest ---

func (h *Handler) ingestEvent(w http.ResponseWriter, r *http.Request) {
	tableName := chi.URLParam(r, "table")
	systemName := auth.SystemName(r.Context())

	var event model.Event
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	event.Table = tableName

	sv, err := h.store.GetCurrentSchema(r.Context(), tableName)
	if err != nil {
		http.Error(w, "unknown table", http.StatusNotFound)
		return
	}

	if err := ingest.Validate(&event, sv); err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}

	if err := h.store.InsertEvent(r.Context(), tableName, sv, event.Data, "rest", systemName); err != nil {
		h.logger.Error().Err(err).Str("table", tableName).Msg("inserting event")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusCreated)
}

// --- Helpers ---

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

// parseColumnInputs converts the flexible map-based column input into typed ColumnDef structs.
func parseColumnInputs(inputs []model.ColumnDefInput) ([]model.ColumnDef, error) {
	var cols []model.ColumnDef
	for _, input := range inputs {
		col := model.ColumnDef{}
		for k, v := range input {
			switch k {
			case "nullable":
				b, ok := v.(bool)
				if !ok {
					return nil, fmt.Errorf("column 'nullable' must be a boolean")
				}
				col.Nullable = b
			case "graph_role":
				col.GraphRole, _ = v.(string)
			case "graph_identity":
				col.GraphIdentity, _ = v.(bool)
			case "entity_type":
				col.EntityType, _ = v.(string)
			default:
				// The only non-metadata key is the column name -> type
				if col.Name == "" {
					col.Name = k
					col.Type, _ = v.(string)
				}
			}
		}
		if col.Name == "" || col.Type == "" {
			return nil, fmt.Errorf("each column must have a name and type")
		}
		cols = append(cols, col)
	}
	return cols, nil
}

// keep fmt import working
var _ = fmt.Sprintf