package consumer

import (
	"context"
	"encoding/json"

	"github.com/sirupsen/logrus"

	"airline-booking/common/kafka"
)

type NotificationConsumer struct {
	consumer *kafka.Consumer
	log      *logrus.Entry
}

func NewNotificationConsumer(brokers []string, log *logrus.Entry) *NotificationConsumer {
	c := kafka.NewConsumer(brokers, "booking.events", "notification-service")
	return &NotificationConsumer{consumer: c, log: log}
}

func (c *NotificationConsumer) Run(ctx context.Context) {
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
		sagaID := headers["saga_id"]

		switch eventType {
		case "SeatReserved":
			var p struct {
				BookingID string `json:"booking_id"`
				SeatID    string `json:"seat_id"`
			}
			if json.Unmarshal(msg.Value, &p) == nil {
				c.log.WithField("saga_id", sagaID).WithField("booking_id", p.BookingID).WithField("seat_id", p.SeatID).
					Info("Notification: seat reserved")
			}
		case "PaymentCompleted":
			var p struct {
				BookingID string `json:"booking_id"`
			}
			if json.Unmarshal(msg.Value, &p) == nil {
				c.log.WithField("saga_id", sagaID).WithField("booking_id", p.BookingID).
					Info("Notification: booking confirmed - send confirmation email")
			}
		case "PaymentFailed":
			var p struct {
				BookingID string `json:"booking_id"`
				Reason    string `json:"reason"`
			}
			if json.Unmarshal(msg.Value, &p) == nil {
				c.log.WithField("saga_id", sagaID).WithField("booking_id", p.BookingID).WithField("reason", p.Reason).
					Warn("Notification: payment failed - send failure alert")
			}
		case "BookingConfirmed":
			var p struct {
				BookingID string `json:"booking_id"`
				UserID    string `json:"user_id"`
			}
			if json.Unmarshal(msg.Value, &p) == nil {
				c.log.WithField("saga_id", sagaID).WithField("booking_id", p.BookingID).WithField("user_id", p.UserID).
					Info("Notification: booking confirmed (final)")
			}
		case "BookingFailed":
			var p struct {
				BookingID string `json:"booking_id"`
				Reason    string `json:"reason"`
			}
			if json.Unmarshal(msg.Value, &p) == nil {
				c.log.WithField("saga_id", sagaID).WithField("booking_id", p.BookingID).WithField("reason", p.Reason).
					Warn("Notification: booking failed")
			}
		case "SeatReleased":
			var p struct {
				BookingID string `json:"booking_id"`
				FlightID  string `json:"flight_id"`
				SeatID    string `json:"seat_id"`
			}
			if json.Unmarshal(msg.Value, &p) == nil {
				c.log.WithField("saga_id", sagaID).WithField("booking_id", p.BookingID).WithField("seat_id", p.SeatID).
					Info("Notification: seat released (compensation)")
			}
		}
		_ = c.consumer.CommitMessages(ctx, msg)
	}
}

func (c *NotificationConsumer) Close() error {
	return c.consumer.Close()
}
