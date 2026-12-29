// Package chain computes the checksums that link audit events together.
//
// Every event's checksum covers the event and the previous checksum. Changing,
// removing or reordering an event therefore breaks every link after it. The
// checksums are HMACs, so nobody can recompute them without Adde's key.
package chain

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

const minKeyLength = 32

// Key signs the chain. Keep it outside the database it protects.
type Key []byte

func NewKey(s string) (Key, error) {
	if len(s) < minKeyLength {
		return nil, fmt.Errorf("chain key must be at least %d characters", minKeyLength)
	}
	return Key(s), nil
}

// Entry is one event in the chain.
type Entry struct {
	Seq           int64
	Prev          []byte // checksum of the previous entry
	Table         string
	SchemaVersion int
	Source        string
	SourceSystem  string
	Origin        string
	IngestedAt    time.Time
	Data          string // exactly as stored
}

// Genesis is the previous checksum of the first entry.
func Genesis() []byte { return make([]byte, sha256.Size) }

// Sum returns the entry's checksum. The data is hashed on its own first, so a
// future version can erase old data and still verify the chain.
func (k Key) Sum(e Entry) []byte {
	// JSON keeps the field boundaries unambiguous.
	b, err := json.Marshal([]any{
		e.Seq, hex.EncodeToString(e.Prev), e.Table, e.SchemaVersion,
		e.Source, e.SourceSystem, e.Origin,
		e.IngestedAt.UTC().Format(time.RFC3339Nano),
		hex.EncodeToString(k.mac("adde-data-v1\n", []byte(e.Data))),
	})
	if err != nil {
		panic(err) // only strings and numbers above
	}
	return k.mac("adde-entry-v1\n", b)
}

func (k Key) mac(label string, b []byte) []byte {
	h := hmac.New(sha256.New, k)
	h.Write([]byte(label))
	h.Write(b)
	return h.Sum(nil)
}
