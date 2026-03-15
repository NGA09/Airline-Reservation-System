package kafka

import (
	"context"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// Message is the Kafka message type (re-exported for handler signatures).
type Message = kafka.Message

// ProcessWithRetry runs handler on msg; on error retries up to maxRetries with exponential backoff.
// After maxRetries failures, if dlt is non-nil the message is published to the DLT topic and nil is returned (caller should commit).
// If dlt is nil, the last error is returned.
func ProcessWithRetry(ctx context.Context, msg kafka.Message, maxRetries int, baseDelay time.Duration, handler func(context.Context, kafka.Message) error, dlt *Producer) error {
	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			delay := baseDelay
			for i := 0; i < attempt-1; i++ {
				delay *= 2
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
		}
		lastErr = handler(ctx, msg)
		if lastErr == nil {
			return nil
		}
		log.Printf("[kafka] process retry attempt %d: %v", attempt+1, lastErr)
	}
	if dlt != nil {
		headers := make(map[string]string)
		for _, h := range msg.Headers {
			headers[h.Key] = string(h.Value)
		}
		headers["x-dlt"] = "1"
		if err := dlt.Publish(ctx, string(msg.Key), msg.Value, headers); err != nil {
			log.Printf("[kafka] DLT publish failed: %v", err)
			return lastErr
		}
		return nil
	}
	return lastErr
}

// Consumer wraps Kafka consumer with group.
type Consumer struct {
	reader *kafka.Reader
}

// NewConsumer creates a consumer for the given topic and group.
func NewConsumer(brokers []string, topic, groupID string) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        1 * time.Second,
		CommitInterval: 0,
	})
	return &Consumer{reader: r}
}

// ReadMessage reads the next message (blocking).
func (c *Consumer) ReadMessage(ctx context.Context) (kafka.Message, error) {
	return c.reader.ReadMessage(ctx)
}

// Headers returns a map of message headers.
func HeadersToMap(msg kafka.Message) map[string]string {
	m := make(map[string]string)
	for _, h := range msg.Headers {
		m[h.Key] = string(h.Value)
	}
	return m
}

// CommitMessage commits the message offset (for manual commit).
func (c *Consumer) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	return c.reader.CommitMessages(ctx, msgs...)
}

// Close closes the consumer (graceful shutdown: stop fetching first).
func (c *Consumer) Close() error {
	return c.reader.Close()
}

// FetchCommit reads message and commits after successful processing (at-least-once).
func (c *Consumer) FetchCommit(ctx context.Context, handler func(ctx context.Context, msg kafka.Message) error) error {
	msg, err := c.ReadMessage(ctx)
	if err != nil {
		return err
	}
	if err := handler(ctx, msg); err != nil {
		return err
	}
	return c.CommitMessages(ctx, msg)
}
