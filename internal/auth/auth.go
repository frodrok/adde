package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"net/http"
	"time"
)

const keyPrefix = "alk_"

// Key represents a stored (hashed) API key.
type Key struct {
	SystemName string    `json:"system_name"`
	Hash       string    `json:"-"`
	CreatedAt  time.Time `json:"created_at"`
}

// Store is the interface for persisting API keys.
// Implementations live in storage/postgres.
type Store interface {
	SaveKey(ctx context.Context, k Key) error
	GetKeyByHash(ctx context.Context, hash string) (*Key, error)
	ListKeys(ctx context.Context) ([]Key, error)
	DeleteKey(ctx context.Context, systemName string) error
}

// Service handles key minting and validation.
type Service struct {
	store    Store
	adminKey string
}

func NewService(store Store, adminKey string) *Service {
	return &Service{store: store, adminKey: adminKey}
}

// Mint generates a new API key for the given system name.
// Returns the plaintext key (only time it's available) and stores the hash.
func (s *Service) Mint(ctx context.Context, systemName string) (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generating key bytes: %w", err)
	}

	plaintext := keyPrefix + hex.EncodeToString(raw)
	hash := hashKey(plaintext)

	k := Key{
		SystemName: systemName,
		Hash:       hash,
		CreatedAt:  time.Now().UTC(),
	}

	if err := s.store.SaveKey(ctx, k); err != nil {
		return "", fmt.Errorf("saving key: %w", err)
	}

	return plaintext, nil
}

// Validate checks an incoming key and returns the associated Key if valid.
func (s *Service) Validate(ctx context.Context, plaintext string) (*Key, error) {
	hash := hashKey(plaintext)
	k, err := s.store.GetKeyByHash(ctx, hash)
	if err != nil {
		return nil, err
	}
	return k, nil
}

func (s *Service) IsAdminKey(plaintext string) bool {
	return subtle.ConstantTimeCompare([]byte(plaintext), []byte(s.adminKey)) == 1
}

func (s *Service) List(ctx context.Context) ([]Key, error) {
	return s.store.ListKeys(ctx)
}

func (s *Service) Delete(ctx context.Context, systemName string) error {
	return s.store.DeleteKey(ctx, systemName)
}

func hashKey(plaintext string) string {
	h := sha256.Sum256([]byte(plaintext))
	return hex.EncodeToString(h[:])
}

// --- Middleware ---

type contextKey string

const contextKeySystem contextKey = "system_name"

// Middleware validates the X-API-Key header.
func (s *Service) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-API-Key")
		if key == "" {
			http.Error(w, "missing X-API-Key", http.StatusUnauthorized)
			return
		}

		// Admin key bypasses store lookup.
		if s.IsAdminKey(key) {
			ctx := context.WithValue(r.Context(), contextKeySystem, "admin")
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		k, err := s.Validate(r.Context(), key)
		if err != nil || k == nil {
			http.Error(w, "invalid API key", http.StatusUnauthorized)
			return
		}

		ctx := context.WithValue(r.Context(), contextKeySystem, k.SystemName)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// AdminOnly rejects non-admin keys.
func (s *Service) AdminOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-API-Key")
		if !s.IsAdminKey(key) {
			http.Error(w, "admin key required", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// SystemName extracts the authenticated system name from context.
func SystemName(ctx context.Context) string {
	v, _ := ctx.Value(contextKeySystem).(string)
	return v
}
