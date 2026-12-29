package kafka

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/frodrok/adde/internal/ingest"
	"github.com/frodrok/adde/internal/model"
	"github.com/rs/zerolog"
	kafkago "github.com/segmentio/kafka-go"
)

// fake records the order of everything the consumer does.
type fake struct {
	messages []kafkago.Message
	did      []string
	failures int // times the store or dead letter topic is unavailable
	stop     context.CancelFunc
	rejected []kafkago.Message
}

func (f *fake) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	if len(f.messages) == 0 {
		f.stop()
		return kafkago.Message{}, ctx.Err()
	}
	m := f.messages[0]
	f.messages = f.messages[1:]
	return m, nil
}
func (f *fake) CommitMessages(_ context.Context, m ...kafkago.Message) error {
	f.did = append(f.did, "commit "+string(m[0].Key))
	return nil
}
func (f *fake) Close() error { return nil }

func (f *fake) down() bool {
	if f.failures > 0 {
		f.failures--
		f.did = append(f.did, "down")
		return true
	}
	return false
}
func (f *fake) Append(_ context.Context, ev model.Event, src model.Source) (*model.Receipt, error) {
	if ev.Table == "nope" {
		return nil, ingest.ErrUnknownTable
	}
	if f.down() {
		return nil, errors.New("connection refused")
	}
	f.did = append(f.did, "store "+src.System+" "+src.Origin)
	return &model.Receipt{}, nil
}

type fakeDLQ struct{ *fake }

func (f fakeDLQ) WriteMessages(_ context.Context, m ...kafkago.Message) error {
	if f.down() {
		return errors.New("connection refused")
	}
	f.did = append(f.did, "reject "+string(m[0].Key))
	f.rejected = append(f.rejected, m...)
	return nil
}

func run(t *testing.T, failures int, msgs ...kafkago.Message) *fake {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &fake{messages: msgs, failures: failures, stop: cancel}
	c := &Consumer{reader: f, deadLetter: fakeDLQ{f}, store: f, log: zerolog.Nop(), retryDelay: time.Millisecond}
	if err := c.Run(ctx); err != nil {
		t.Fatal(err)
	}
	return f
}

func msg(key, value string, offset int64) kafkago.Message {
	return kafkago.Message{Topic: "t", Offset: offset, Key: []byte(key), Value: []byte(value), Time: time.UnixMilli(5),
		Headers: []kafkago.Header{{Key: SystemHeader, Value: []byte("crm")}}}
}

func TestCommitsOnlyAfterStoring(t *testing.T) {
	f := run(t, 2, msg("a", `{"table":"x"}`, 7), msg("b", `{"table":"x"}`, 8))
	want := []string{"down", "down", "store crm t/0/7@5", "commit a", "store crm t/0/8@5", "commit b"}
	if !slices.Equal(f.did, want) {
		t.Fatalf("got  %q\nwant %q", f.did, want)
	}
}

func TestBadEventsGoToDeadLetterAndDoNotBlock(t *testing.T) {
	f := run(t, 1, msg("a", `not json`, 1), msg("b", `{"table":"nope"}`, 2), msg("c", `{"table":"x"}`, 3))
	want := []string{"down", "reject a", "commit a", "reject b", "commit b", "store crm t/0/3@5", "commit c"}
	if !slices.Equal(f.did, want) {
		t.Fatalf("got  %q\nwant %q", f.did, want)
	}
	r := f.rejected[0]
	if string(r.Value) != "not json" || !strings.Contains(string(r.Headers[1].Value), "invalid JSON") {
		t.Fatalf("rejected message lost its content or reason: %+v", r)
	}
}
