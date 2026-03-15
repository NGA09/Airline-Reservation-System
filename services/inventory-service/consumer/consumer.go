package consumer

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"airline-booking/common/kafka"
	"airline-booking/services/inventory-service/repository"
)

const (
	TopicBookingEvents = "booking.events"
	GroupInventory     = "inventory-service"
)

type BookingStartedPayload struct {
	BookingID    string   `json:"booking_id"`
	FlightID     string   `json:"flight_id"`
	UserID       string   `json:"user_id"`
	PassengerIDs []string `json:"passenger_ids"`
}

type SeatReservedPayload struct {
	BookingID string `json:"booking_id"`
	FlightID  string `json:"flight_id"`
	SeatID   string `json:"seat_id"`
	SagaID   string `json:"saga_id"`
}

type BookingConsumer struct {
	consumer *kafka.Consumer
	producer *kafka.Producer
	repo    *repository.Repository
	log     *logrus.Entry
}

func NewBookingConsumer(broker string, repo *repository.Repository, log *logrus.Entry, producer *kafka.Producer) *BookingConsumer {
	c := kafka.NewConsumer([]string{broker}, TopicBookingEvents, GroupInventory)
	return &BookingConsumer{consumer: c, producer: producer, repo: repo, log: log}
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
		headers := kafka.HeadersToMap(msg)
		eventType := headers["event_type"]
		eventID := headers["event_id"]
		sagaID := headers["saga_id"]

		if eventType != "BookingStarted" && eventType != "PaymentFailed" {
			_ = c.consumer.CommitMessages(ctx, msg)
			continue
		}

		if eventType == "PaymentFailed" {
			var pf struct {
				BookingID string `json:"booking_id"`
				FlightID  string `json:"flight_id"`
				SeatID    string `json:"seat_id"`
				SagaID    string `json:"saga_id"`
			}
			if err := json.Unmarshal(msg.Value, &pf); err != nil {
				_ = c.consumer.CommitMessages(ctx, msg)
				continue
			}
			released, flightID, seatID, _ := c.repo.ReleaseSeatBySagaID(ctx, pf.SagaID)
			if released {
				c.log.WithField("saga_id", pf.SagaID).Info("SeatReleased (compensation)")
				body, _ := json.Marshal(map[string]string{
					"booking_id": pf.BookingID, "flight_id": flightID, "seat_id": seatID, "saga_id": pf.SagaID,
				})
				_ = c.producer.Publish(ctx, pf.SagaID, body, map[string]string{
					"event_type": "SeatReleased", "event_id": uuid.New().String(), "saga_id": pf.SagaID, "correlation_id": headers["correlation_id"],
				})
			}
			_ = c.consumer.CommitMessages(ctx, msg)
			continue
		}

		already, _ := c.repo.AlreadyProcessed(ctx, eventID)
		if already {
			_ = c.consumer.CommitMessages(ctx, msg)
			continue
		}

		var payload BookingStartedPayload
		if err := json.Unmarshal(msg.Value, &payload); err != nil {
			c.log.WithError(err).Error("unmarshal BookingStarted")
			_ = c.consumer.CommitMessages(ctx, msg)
			continue
		}

		seatID, err := c.repo.GetOneAvailableSeat(ctx, payload.FlightID)
		if err != nil {
			c.log.WithError(err).WithField("saga_id", sagaID).Error("get available seat")
			_ = c.consumer.CommitMessages(ctx, msg)
			continue
		}
		ok, err := c.repo.ReserveSeat(ctx, payload.FlightID, seatID, sagaID, payload.BookingID)
		if err != nil {
			c.log.WithError(err).Error("reserve seat")
			_ = c.consumer.CommitMessages(ctx, msg)
			continue
		}
		_ = c.repo.MarkEventProcessed(ctx, eventID)
		_ = c.consumer.CommitMessages(ctx, msg)

		if ok {
			c.log.WithField("saga_id", sagaID).WithField("seat_id", seatID).Info("SeatReserved")
			out := SeatReservedPayload{BookingID: payload.BookingID, FlightID: payload.FlightID, SeatID: seatID, SagaID: sagaID}
			body, _ := json.Marshal(out)
			_ = c.producer.Publish(ctx, sagaID, body, map[string]string{
				"event_type": "SeatReserved", "event_id": uuid.New().String(), "saga_id": sagaID, "correlation_id": headers["correlation_id"],
			})
		}
	}
}

func (c *BookingConsumer) Close() error {
	return c.consumer.Close()
}
