package kafka

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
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

func (h *Handler) Run(ctx context.Context) error {
	for {
		msg, err := h.reader.Fetch(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, io.EOF) {
				return nil
			}
			h.log.Errorf("fetch: %v", err)
			metrics.ProcessErrors.Inc()
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
				return nil
			}
			continue
		}

		h.log.Printf("new msg: %s", string(msg.Value))
		if err := h.handle(ctx, msg); err != nil {
			metrics.ProcessErrors.Inc()
			// TODO: DLQ
		}
		if err := h.reader.Commit(ctx, msg); err != nil {
			h.log.Errorf("commit: %v", err)
		}
	}
}

func (h *Handler) handle(ctx context.Context, msg kafkago.Message) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var ev models.TelemetryEvent
	if err := json.Unmarshal(msg.Value, &ev); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}

	out, err := mapEvent(process(ev))
	if err != nil {
		return fmt.Errorf("map: %w", err)
	}
	if err := h.writer.Write(ctx, []kafkago.Message{out}); err != nil {
		return fmt.Errorf("write: %w", err)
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
