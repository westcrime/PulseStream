package kafka

import (
	"context"
	"encoding/json/v2"
	"time"
	"uuid"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/westcrime77/PulseStream/pkg/kafka"
	"github.com/westcrime77/PulseStream/pkg/kafka/models"
	"github.com/westcrime77/PulseStream/services/processor/internal/metrics"
)

type Logger interface {
	Errorf(format string, v ...any)
	Printf(format string, v ...any)
}

type Handler struct {
	log    Logger
	writer *kafka.Writer
	reader *kafka.Reader
}

func New(log Logger, writer *kafka.Writer, reader *kafka.Reader) *Handler {
	return &Handler{
		log:    log,
		writer: writer,
		reader: reader,
	}
}

func (h *Handler) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
			msg, err := h.reader.Fetch(ctx)
			if err != nil {
				h.log.Errorf("failed to read data from kafka: %v", err)
				// TODO: Add publishing to DLQ
				metrics.ProcessErrors.Inc()
				continue
			}

			ctxWithTimeout, _ := context.WithTimeout(ctx, time.Second)
			go func() {
				err := h.handle(ctxWithTimeout, msg)
				if err != nil {
					// TODO: Add publishing to DLQ
					metrics.ProcessErrors.Inc()
				}
			}()
		}
	}
}

func (h *Handler) handle(ctx context.Context, msg kafkago.Message) error {
	h.log.Printf(string(msg.Value))
	var telemetryEvent models.TelemetryEvent
	err := json.Unmarshal(msg.Value, &telemetryEvent)
	if err != nil {
		h.log.Errorf("failed to unmarshal telemetry event: %v", err)
		return err
	}
	kafkaMessage, err := mapEvent(process(telemetryEvent))
	err = h.writer.Write(ctx, []kafkago.Message{kafkaMessage})
	if err != nil {
		h.log.Errorf("failed to write data to kafka: %v", err)
		return err
	}
	return nil
}

func mapEvent(event models.ProcessedTelemetryEvent) (kafkago.Message, error) {
	raw, err := json.Marshal(models.ProcessedTelemetryEvent{
		DeviceID:    event.DeviceID,
		Type:        event.Type,
		Value:       event.Value,
		Timestamp:   event.Timestamp,
		EventID:     event.EventID,
		ProcessedAt: event.ProcessedAt,
	})
	if err != nil {
		return kafkago.Message{}, err
	}
	return kafkago.Message{
		Key:   []byte(event.DeviceID),
		Value: raw,
	}, nil
}

func process(event models.TelemetryEvent) models.ProcessedTelemetryEvent {
	return models.ProcessedTelemetryEvent{
		EventID:     uuid.NewV7().String(),
		DeviceID:    event.DeviceID,
		Timestamp:   event.Timestamp,
		Value:       event.Value,
		ProcessedAt: time.Now(),
		Type:        event.Type,
	}
}
