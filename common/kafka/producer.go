package kafka

import (
	"context"
	"encoding/json"

	"github.com/segmentio/kafka-go"
)

// Producer wraps Kafka producer with correlation/saga headers.
type Producer struct {
	writer *kafka.Writer
}

// NewProducer creates a Kafka producer for the given topic.
func NewProducer(brokers []string, topic string) *Producer {
	w := &kafka.Writer{
		Addr:     kafka.TCP(brokers[0]),
		Topic:    topic,
		Balancer: &kafka.Hash{}, // partition by key (saga_id)
	}
	return &Producer{writer: w}
}

// Publish sends a message with optional correlation_id and saga_id headers.
func (p *Producer) Publish(ctx context.Context, key string, value []byte, headers map[string]string) error {
	msg := kafka.Message{
		Key:   []byte(key),
		Value: value,
	}
	for k, v := range headers {
		msg.Headers = append(msg.Headers, kafka.Header{Key: k, Value: []byte(v)})
	}
	return p.writer.WriteMessages(ctx, msg)
}

// PublishJSON serializes v to JSON and publishes.
func (p *Producer) PublishJSON(ctx context.Context, key string, v interface{}, headers map[string]string) error {
	value, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return p.Publish(ctx, key, value, headers)
}

// Close closes the producer.
func (p *Producer) Close() error {
	return p.writer.Close()
}
