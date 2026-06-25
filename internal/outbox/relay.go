package outbox

import (
	"context"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"

	"meme-generator/internal/kafkax"
	"meme-generator/internal/model"
)

type Relay struct {
	db     *gorm.DB
	writer kafkax.Writer
}

func NewRelay(db *gorm.DB, writer kafkax.Writer) *Relay {
	return &Relay{db: db, writer: writer}
}

func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.publishBatch(ctx)
		}
	}
}

func (r *Relay) publishBatch(ctx context.Context) {
	var events []model.OutboxEvent
	if err := r.db.Where("published_at IS NULL").Order("created_at ASC").Limit(20).Find(&events).Error; err != nil {
		log.Printf("outbox query failed: %v", err)
		return
	}

	for _, event := range events {
		if ctx.Err() != nil {
			return
		}
		msg := kafka.Message{
			Topic: event.Topic,
			Key:   []byte(event.MessageKey),
			Value: event.Payload,
			Time:  time.Now(),
		}
		if err := r.writer.WriteMessages(ctx, msg); err != nil {
			log.Printf("outbox publish failed id=%s topic=%s: %v", event.ID, event.Topic, err)
			_ = r.db.Model(&model.OutboxEvent{}).Where("id = ?", event.ID).Update("last_error", err.Error()).Error
			continue
		}
		now := time.Now().UTC()
		_ = r.db.Model(&model.OutboxEvent{}).Where("id = ? AND published_at IS NULL", event.ID).Updates(map[string]any{
			"published_at": &now,
			"last_error":   "",
		}).Error
	}
}
