package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"

	"meme-generator/internal/config"
	"meme-generator/internal/kafkax"
	"meme-generator/internal/message"
	"meme-generator/internal/metrics"
	"meme-generator/internal/model"
	"meme-generator/internal/openrouter"
)

type Worker struct {
	db        *gorm.DB
	reader    kafkax.Reader
	writer    kafkax.Writer
	generator openrouter.Generator
	cfg       config.Config
}

func New(db *gorm.DB, reader kafkax.Reader, writer kafkax.Writer, generator openrouter.Generator, cfg config.Config) *Worker {
	return &Worker{db: db, reader: reader, writer: writer, generator: generator, cfg: cfg}
}

func (w *Worker) Run(ctx context.Context) error {
	for {
		msg, err := w.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}

		if err := w.handle(ctx, msg); err != nil {
			log.Printf("handle kafka message failed topic=%s partition=%d offset=%d: %v", msg.Topic, msg.Partition, msg.Offset, err)
		}
		if err := w.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("commit kafka message failed: %v", err)
		}
	}
}

func (w *Worker) handle(ctx context.Context, msg kafka.Message) error {
	var event message.GenerateRequest
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return err
	}

	var task model.MemeTask
	if err := w.db.Where("id = ?", event.TaskID).First(&task).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return err
	}
	if task.Status == model.TaskSucceeded {
		return nil
	}

	startedAt := time.Now().UTC()
	if err := w.db.Model(&model.MemeTask{}).Where("id = ? AND status IN ?", event.TaskID, []string{model.TaskQueued, model.TaskPending, model.TaskFailed}).Updates(map[string]any{
		"status":        model.TaskProcessing,
		"started_at":    &startedAt,
		"error_message": "",
	}).Error; err != nil {
		return err
	}

	genCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	result, err := w.generator.GenerateImage(genCtx, openrouter.GenerateRequest{
		TaskID:      event.TaskID,
		Prompt:      event.Prompt,
		Style:       event.Style,
		IncludeText: event.IncludeText,
		CaptionText: event.CaptionText,
	})
	if err != nil {
		metrics.IncWorkerFailed()
		return w.failTask(ctx, event, err)
	}

	completedAt := time.Now().UTC()
	err = w.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&model.MemeTask{}).Where("id = ?", event.TaskID).Updates(map[string]any{
			"status":        model.TaskSucceeded,
			"result_url":    result.AssetURL,
			"completed_at":  &completedAt,
			"error_message": "",
		}).Error; err != nil {
			return err
		}
		memeResult := model.MemeResult{
			ID:        uuid.NewString(),
			TaskID:    event.TaskID,
			UserID:    event.UserID,
			AssetURL:  result.AssetURL,
			Provider:  result.Provider,
			CreatedAt: completedAt,
		}
		return tx.Where(model.MemeResult{TaskID: event.TaskID}).Assign(memeResult).FirstOrCreate(&memeResult).Error
	})
	if err != nil {
		return err
	}
	metrics.ObserveWorkerSuccess(completedAt.Sub(startedAt))

	return w.publishResult(ctx, message.GenerateResult{
		EventID:   uuid.NewString(),
		TaskID:    event.TaskID,
		UserID:    event.UserID,
		Status:    model.TaskSucceeded,
		ResultURL: result.AssetURL,
		TraceID:   event.TraceID,
		CreateAt:  completedAt,
	})
}

func (w *Worker) failTask(ctx context.Context, event message.GenerateRequest, cause error) error {
	completedAt := time.Now().UTC()
	if err := w.db.Model(&model.MemeTask{}).Where("id = ?", event.TaskID).Updates(map[string]any{
		"status":        model.TaskFailed,
		"completed_at":  &completedAt,
		"error_message": cause.Error(),
	}).Error; err != nil {
		return err
	}
	return w.publishResult(ctx, message.GenerateResult{
		EventID:  uuid.NewString(),
		TaskID:   event.TaskID,
		UserID:   event.UserID,
		Status:   model.TaskFailed,
		Error:    cause.Error(),
		TraceID:  event.TraceID,
		CreateAt: completedAt,
	})
}

func (w *Worker) publishResult(ctx context.Context, event message.GenerateResult) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return w.writer.WriteMessages(ctx, kafka.Message{
		Topic: w.cfg.KafkaTopicResult,
		Key:   []byte(event.TaskID),
		Value: payload,
		Time:  time.Now(),
	})
}
