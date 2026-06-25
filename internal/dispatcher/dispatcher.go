package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"meme-generator/internal/kafkax"
	"meme-generator/internal/message"
	"meme-generator/internal/metrics"
	"meme-generator/internal/model"
	"meme-generator/internal/realtime"
)

type Dispatcher struct {
	db     *gorm.DB
	redis  *redis.Client
	reader kafkax.Reader
	hub    *realtime.Hub
}

func New(db *gorm.DB, redisClient *redis.Client, reader kafkax.Reader, hub *realtime.Hub) *Dispatcher {
	return &Dispatcher{
		db:     db,
		redis:  redisClient,
		reader: reader,
		hub:    hub,
	}
}

func (d *Dispatcher) Run(ctx context.Context) error {
	for {
		msg, err := d.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}

		if err := d.handle(ctx, msg.Value); err != nil {
			log.Printf("dispatch result failed: %v", err)
		}
		if err := d.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("commit result message failed: %v", err)
		}
	}
}

func (d *Dispatcher) handle(ctx context.Context, payload []byte) error {
	var result message.GenerateResult
	if err := json.Unmarshal(payload, &result); err != nil {
		return err
	}
	if strings.TrimSpace(result.EventID) == "" {
		return errors.New("result event missing event_id")
	}

	ok, err := d.redis.SetNX(ctx, realtime.DedupeKey(result.EventID), "1", 24*time.Hour).Result()
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	envelope := realtime.Envelope{
		Type:      "meme.generate.result",
		EventID:   result.EventID,
		TaskID:    result.TaskID,
		UserID:    result.UserID,
		Status:    result.Status,
		ResultURL: result.ResultURL,
		Error:     result.Error,
		CreatedAt: result.CreateAt,
	}
	bytes, err := json.Marshal(envelope)
	if err != nil {
		return err
	}

	deliveryStatus := model.DeliveryStoredOffline
	if d.hub.SendToUser(ctx, result.UserID, bytes) {
		deliveryStatus = model.DeliveryDeliveredOnline
		metrics.IncDeliveryOnline()
	} else {
		if err := d.hub.StoreOffline(ctx, result.UserID, bytes); err != nil {
			return err
		}
		metrics.IncDeliveryOffline()
	}
	return d.upsertDelivery(result, deliveryStatus)
}

func (d *Dispatcher) upsertDelivery(result message.GenerateResult, status string) error {
	now := time.Now().UTC()
	record := model.DeliveryRecord{
		ID:        uuid.NewString(),
		EventID:   result.EventID,
		UserID:    result.UserID,
		TaskID:    result.TaskID,
		Status:    status,
		CreatedAt: now,
		UpdatedAt: now,
	}
	return d.db.Where(model.DeliveryRecord{EventID: result.EventID}).Assign(map[string]any{
		"status":     status,
		"updated_at": now,
	}).FirstOrCreate(&record).Error
}
