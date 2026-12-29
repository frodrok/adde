// Package kafka reads audit events from a Kafka topic.
package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/frodrok/adde/internal/config"
	"github.com/frodrok/adde/internal/ingest"
	"github.com/frodrok/adde/internal/model"
	"github.com/rs/zerolog"
	kafkago "github.com/segmentio/kafka-go"
)

// SystemHeader names the message header that says which system sent the event.
// Adde cannot check it: use Kafka's own access control to decide who may write.
const SystemHeader = "adde-system"

type Store interface {
	Append(ctx context.Context, ev model.Event, src model.Source) (*model.Receipt, error)
}

type reader interface {
	FetchMessage(ctx context.Context) (kafkago.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

type writer interface {
	WriteMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

type Consumer struct {
	reader     reader
	deadLetter writer
	store      Store
	log        zerolog.Logger
	retryDelay time.Duration
}

func New(cfg config.KafkaConfig, deadLetterTopic string, store Store, log zerolog.Logger) (*Consumer, error) {
	tlsCfg, err := tlsConfig(cfg.TLS)
	if err != nil {
		return nil, err
	}
	return &Consumer{
		reader: kafkago.NewReader(kafkago.ReaderConfig{
			Brokers:               cfg.Brokers,
			Topic:                 cfg.Topic,
			GroupID:               cfg.GroupID,
			StartOffset:           kafkago.FirstOffset,
			WatchPartitionChanges: true,
			MaxWait:               time.Second,
			Dialer:                &kafkago.Dialer{Timeout: 10 * time.Second, DualStack: true, TLS: tlsCfg},
			ErrorLogger:           kafkago.LoggerFunc(func(f string, a ...any) { log.Warn().Msgf("kafka: "+f, a...) }),
		}),
		deadLetter: &kafkago.Writer{
			Addr:         kafkago.TCP(cfg.Brokers...),
			Topic:        deadLetterTopic,
			RequiredAcks: kafkago.RequireAll,
			BatchTimeout: 10 * time.Millisecond,
			Transport:    &kafkago.Transport{TLS: tlsCfg},
		},
		store:      store,
		log:        log,
		retryDelay: time.Second,
	}, nil
}

// Run stores events until ctx is cancelled. A message is committed only once it
// is in Postgres or in the dead letter topic, so a crash never loses one.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.reader.Close()
	defer c.deadLetter.Close()
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading from kafka: %w", err)
		}
		if !c.retry(ctx, "handling message", func() error { return c.handle(ctx, msg) }) {
			return nil
		}
		// If this fails after all, the message comes back and is recognised.
		if !c.retry(ctx, "committing offset", func() error { return c.reader.CommitMessages(ctx, msg) }) {
			return nil
		}
	}
}

func (c *Consumer) handle(ctx context.Context, msg kafkago.Message) error {
	ev, err := ingest.Decode(msg.Value)
	if err == nil {
		_, err = c.store.Append(ctx, ev, model.Source{Kind: "kafka", System: system(msg), Origin: origin(msg)})
	}
	if err == nil || !ingest.Rejected(err) {
		return err
	}
	// The payload can hold personal data, so only its position is logged.
	c.log.Warn().Str("origin", origin(msg)).Str("reason", err.Error()).Msg("event sent to dead letter topic")
	return c.deadLetter.WriteMessages(ctx, kafkago.Message{
		Key:   msg.Key,
		Value: msg.Value,
		Headers: append(append([]kafkago.Header{}, msg.Headers...),
			kafkago.Header{Key: "adde-error", Value: []byte(err.Error())},
			kafkago.Header{Key: "adde-origin", Value: []byte(origin(msg))}),
	})
}

// retry repeats f until it succeeds. It returns false if ctx ended first.
// Waiting keeps the events in order while Postgres or Kafka is away.
func (c *Consumer) retry(ctx context.Context, what string, f func() error) bool {
	delay := c.retryDelay
	for {
		err := f()
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		c.log.Error().Err(err).Msg(what + " failed, trying again")
		select {
		case <-ctx.Done():
			return false
		case <-time.After(delay):
		}
		delay = min(delay*2, 30*c.retryDelay)
	}
}

// origin identifies a message. The timestamp tells a redelivered message from
// a new one with the same offset, which happens if the topic is recreated.
func origin(m kafkago.Message) string {
	return fmt.Sprintf("%s/%d/%d@%d", m.Topic, m.Partition, m.Offset, m.Time.UnixMilli())
}

func system(m kafkago.Message) string {
	for _, h := range m.Headers {
		if h.Key == SystemHeader && len(h.Value) > 0 {
			// Quoted if it holds bytes Postgres cannot store as text.
			if q := strconv.Quote(string(h.Value)); q != `"`+string(h.Value)+`"` {
				return q
			}
			return string(h.Value)
		}
	}
	return "unknown"
}

func tlsConfig(cfg config.TLSConfig) (*tls.Config, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	out := &tls.Config{MinVersion: tls.VersionTLS12}
	if cfg.CACert != "" {
		pem, err := os.ReadFile(cfg.CACert)
		if err != nil {
			return nil, fmt.Errorf("reading kafka CA certificate: %w", err)
		}
		out.RootCAs = x509.NewCertPool()
		if !out.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("the kafka CA file has no certificates")
		}
	}
	if cfg.ClientCert != "" || cfg.ClientKey != "" {
		cert, err := tls.LoadX509KeyPair(cfg.ClientCert, cfg.ClientKey)
		if err != nil {
			return nil, fmt.Errorf("loading kafka client certificate: %w", err)
		}
		out.Certificates = []tls.Certificate{cert}
	}
	return out, nil
}
