package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/frodrok/adde/internal/auth"
	"github.com/frodrok/adde/internal/ingest"
	"github.com/frodrok/adde/internal/model"
	"github.com/frodrok/adde/internal/storage/postgres"
	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"
)

// SchemaStore is the subset of storage needed by the REST handler.
type SchemaStore interface {
	GetCurrentSchema(ctx context.Context, tableName string) (*model.SchemaVersion, error)
	ListSchemas(ctx context.Context) ([]model.SchemaVersion, error)
	UpsertSchema(ctx context.Context, tableName string, cols []model.ColumnDef, changedBy string) (*model.SchemaVersion, error)
	DeleteSchema(ctx context.Context, tableName string) error
	Append(ctx context.Context, ev model.Event, src model.Source) (*model.Receipt, error)
	Head(ctx context.Context) (model.Receipt, error)
	Verify(ctx context.Context, checkpoint *model.Receipt) (*postgres.Verification, error)
}

const maxBody = 1 << 20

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
	r.Use(func(next http.Handler) http.Handler { return http.MaxBytesHandler(next, maxBody) })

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

	// Checksums
	r.Get("/api/chain/head", h.chainHead)
	r.With(h.auth.AdminOnly).Get("/api/chain/verify", h.verifyChain)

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
		h.fail(w, err, "upserting schema")
		return
	}

	writeJSON(w, http.StatusOK, sv)
}

func (h *Handler) getSchema(w http.ResponseWriter, r *http.Request) {
	tableName := chi.URLParam(r, "table")
	sv, err := h.store.GetCurrentSchema(r.Context(), tableName)
	if err != nil {
		h.fail(w, err, "reading schema")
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
		h.fail(w, err, "deleting schema")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// --- Event ingest ---

func (h *Handler) ingestEvent(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "could not read the body (limit 1 MiB)", http.StatusBadRequest)
		return
	}
	event, err := ingest.Decode(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	event.Table = chi.URLParam(r, "table")

	receipt, err := h.store.Append(r.Context(), event, model.Source{Kind: "rest", System: auth.SystemName(r.Context())})
	if err != nil {
		h.fail(w, err, "storing event")
		return
	}
	writeJSON(w, http.StatusCreated, receipt)
}

// --- Checksums ---

func (h *Handler) chainHead(w http.ResponseWriter, r *http.Request) {
	head, err := h.store.Head(r.Context())
	if err != nil {
		h.fail(w, err, "reading chain head")
		return
	}
	writeJSON(w, http.StatusOK, head)
}

// verifyChain checks the whole log. With ?seq= and ?hash= from an earlier
// head, it also checks that nothing up to there was removed or replaced.
func (h *Handler) verifyChain(w http.ResponseWriter, r *http.Request) {
	var checkpoint *model.Receipt
	if q := r.URL.Query(); q.Has("seq") || q.Has("hash") {
		seq, err := strconv.ParseInt(q.Get("seq"), 10, 64)
		if err != nil || seq < 1 || len(q.Get("hash")) != 64 {
			http.Error(w, "a checkpoint needs both seq and hash", http.StatusBadRequest)
			return
		}
		checkpoint = &model.Receipt{Seq: seq, Hash: q.Get("hash")}
	}
	// A long log takes longer than the server's normal write timeout.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
	v, err := h.store.Verify(r.Context(), checkpoint)
	if err != nil {
		h.fail(w, err, "verifying chain")
		return
	}
	if !v.OK {
		h.logger.Error().Int64("seq", v.Seq).Str("problem", v.Problem).Msg("the log does not verify")
	}
	writeJSON(w, http.StatusOK, v)
}

// --- Helpers ---

// fail answers with the status that fits the error.
func (h *Handler) fail(w http.ResponseWriter, err error, doing string) {
	switch {
	case errors.Is(err, ingest.ErrUnknownTable):
		http.Error(w, err.Error(), http.StatusNotFound)
	case errors.Is(err, postgres.ErrHasEvents):
		http.Error(w, err.Error(), http.StatusConflict)
	case ingest.Rejected(err):
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
	default:
		h.logger.Error().Err(err).Msg(doing)
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}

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
