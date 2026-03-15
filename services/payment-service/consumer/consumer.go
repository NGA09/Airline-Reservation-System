package consumer

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"airline-booking/common/kafka"
	"airline-booking/services/payment-service/repository"
)

type SeatReservedPayload struct {
	BookingID string `json:"booking_id"`
	FlightID  string `json:"flight_id"`
	SeatID    string `json:"seat_id"`
	SagaID    string `json:"saga_id"`
}

type PaymentCompletedPayload struct {
	PaymentID   string `json:"payment_id"`
	BookingID   string `json:"booking_id"`
	SagaID      string `json:"saga_id"`
	AmountCents int64  `json:"amount_cents"`
}

type PaymentFailedPayload struct {
	PaymentID string `json:"payment_id"`
	BookingID string `json:"booking_id"`
	SagaID    string `json:"saga_id"`
	Reason    string `json:"reason"`
}

type PaymentConsumer struct {
	consumer *kafka.Consumer
	repo    *repository.Repository
	producer *kafka.Producer
	log     *logrus.Entry
}

func NewPaymentConsumer(brokers []string, repo *repository.Repository, producer *kafka.Producer, log *logrus.Entry) *PaymentConsumer {
	c := kafka.NewConsumer(brokers, "booking.events", "payment-service")
	return &PaymentConsumer{consumer: c, repo: repo, producer: producer, log: log}
}

func (c *PaymentConsumer) Run(ctx context.Context) {
	for {
		msg, err := c.consumer.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.log.WithError(err).Error("kafka read")
			continue
		}
		headers := kafka.HeadersToMap(msg)
		eventType := headers["event_type"]
		eventID := headers["event_id"]
		sagaID := headers["saga_id"]
		corrID := headers["correlation_id"]

		already, _ := c.repo.AlreadyProcessed(ctx, eventID)
		if already {
			_ = c.consumer.CommitMessages(ctx, msg)
			continue
		}

		if eventType != "SeatReserved" {
			_ = c.consumer.CommitMessages(ctx, msg)
			continue
		}

		var p SeatReservedPayload
		if json.Unmarshal(msg.Value, &p) != nil {
			_ = c.consumer.CommitMessages(ctx, msg)
			continue
		}

		amountCents := int64(19999) // demo amount
		paymentID, err := c.repo.CreatePayment(ctx, p.BookingID, p.SagaID, amountCents)
		if err != nil {
			_ = c.consumer.CommitMessages(ctx, msg)
			continue
		}

		_ = c.repo.MarkEventProcessed(ctx, eventID)
		_ = c.consumer.CommitMessages(ctx, msg)

		// Complete payment: update status to COMPLETED and notify saga
		if err := c.repo.SetStatus(ctx, paymentID, "COMPLETED"); err != nil {
			c.log.WithError(err).WithField("payment_id", paymentID).Error("failed to set payment COMPLETED")
			continue
		}
		body, _ := json.Marshal(PaymentCompletedPayload{PaymentID: paymentID, BookingID: p.BookingID, SagaID: p.SagaID, AmountCents: amountCents})
		_ = c.producer.Publish(ctx, sagaID, body, map[string]string{
			"event_type": "PaymentCompleted", "event_id": uuid.New().String(), "saga_id": sagaID, "correlation_id": corrID,
		})
		c.log.WithField("saga_id", sagaID).WithField("payment_id", paymentID).Info("Payment completed, status updated to COMPLETED")
	}
}

func (c *PaymentConsumer) Close() error {
	return c.consumer.Close()
}
