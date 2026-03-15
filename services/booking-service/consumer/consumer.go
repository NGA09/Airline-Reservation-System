package consumer

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"airline-booking/common/kafka"
	"airline-booking/services/booking-service/repository"
)

const maxRetries = 3
const retryBaseDelay = 1 * time.Second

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
	BookingID string `json:"booking_id"`
	SagaID    string `json:"saga_id"`
	Reason    string `json:"reason"`
}

type BookingConsumer struct {
	consumer   *kafka.Consumer
	producer   *kafka.Producer
	dltProducer *kafka.Producer
	repo       *repository.Repository
	log        *logrus.Entry
}

func NewBookingConsumer(brokers []string, repo *repository.Repository, log *logrus.Entry, producer *kafka.Producer, dltProducer *kafka.Producer) *BookingConsumer {
	c := kafka.NewConsumer(brokers, "booking.events", "booking-service")
	return &BookingConsumer{consumer: c, producer: producer, dltProducer: dltProducer, repo: repo, log: log}
}

func (c *BookingConsumer) Run(ctx context.Context) {
	for {
		msg, err := c.consumer.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.log.WithError(err).Error("kafka read")
			continue
		}
		err = kafka.ProcessWithRetry(ctx, msg, maxRetries, retryBaseDelay, c.processMessage, c.dltProducer)
		if err != nil {
			c.log.WithError(err).Error("process message failed after retries")
			continue
		}
		_ = c.consumer.CommitMessages(ctx, msg)
	}
}

func (c *BookingConsumer) processMessage(ctx context.Context, msg kafka.Message) error {
	headers := kafka.HeadersToMap(msg)
	eventType := headers["event_type"]
	eventID := headers["event_id"]

	already, _ := c.repo.AlreadyProcessed(ctx, eventID)
	if already {
		return nil
	}

	switch eventType {
	case "SeatReserved":
		var p SeatReservedPayload
		if json.Unmarshal(msg.Value, &p) != nil {
			return nil
		}
		if err := c.repo.SetSeatAndStatus(ctx, p.BookingID, p.SeatID, "PENDING"); err != nil {
			return err
		}
		if err := c.repo.MarkEventProcessed(ctx, eventID); err != nil {
			return err
		}
		c.log.WithField("saga_id", p.SagaID).Info("SeatReserved applied")
	case "PaymentCompleted":
		var p PaymentCompletedPayload
		if json.Unmarshal(msg.Value, &p) != nil {
			return nil
		}
		if err := c.repo.SetStatus(ctx, p.BookingID, "CONFIRMED"); err != nil {
			return err
		}
		if err := c.repo.MarkEventProcessed(ctx, eventID); err != nil {
			return err
		}
		c.log.WithField("saga_id", p.SagaID).Info("BookingConfirmed")
		row, _ := c.repo.GetBooking(ctx, p.BookingID)
		userID := ""
		if row != nil {
			userID = row.UserID
		}
		body, _ := json.Marshal(map[string]string{"booking_id": p.BookingID, "user_id": userID, "saga_id": p.SagaID})
		if err := c.producer.Publish(ctx, p.SagaID, body, map[string]string{
			"event_type": "BookingConfirmed", "event_id": uuid.New().String(), "saga_id": p.SagaID, "correlation_id": headers["correlation_id"],
		}); err != nil {
			return err
		}
	case "PaymentFailed":
		var p PaymentFailedPayload
		if json.Unmarshal(msg.Value, &p) != nil {
			return nil
		}
		if err := c.repo.SetStatus(ctx, p.BookingID, "FAILED"); err != nil {
			return err
		}
		if err := c.repo.MarkEventProcessed(ctx, eventID); err != nil {
			return err
		}
		c.log.WithField("saga_id", p.SagaID).Info("BookingFailed")
		body, _ := json.Marshal(map[string]string{"booking_id": p.BookingID, "saga_id": p.SagaID, "reason": p.Reason})
		if err := c.producer.Publish(ctx, p.SagaID, body, map[string]string{
			"event_type": "BookingFailed", "event_id": uuid.New().String(), "saga_id": p.SagaID, "correlation_id": headers["correlation_id"],
		}); err != nil {
			return err
		}
	default:
		return nil
	}
	return nil
}

func (c *BookingConsumer) Close() error {
	return c.consumer.Close()
}
