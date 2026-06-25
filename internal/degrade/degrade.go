package degrade

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"

	"meme-generator/internal/config"
	"meme-generator/internal/model"
)

const (
	Level0 = "L0"
	Level1 = "L1"
	Level2 = "L2"
	Level3 = "L3"

	StateKey            = "degrade:state"
	RecoverCandidateKey = "degrade:recover:candidate"
)

type State struct {
	Level            string    `json:"level"`
	Reason           string    `json:"reason"`
	KafkaLag         int64     `json:"kafka_lag"`
	PendingTasks     int64     `json:"pending_tasks"`
	ProcessingTasks  int64     `json:"processing_tasks"`
	UpdatedAt        time.Time `json:"updated_at"`
	LastLevelChanged time.Time `json:"last_level_changed"`
}

type recoverCandidate struct {
	Level string `json:"level"`
	Count int    `json:"count"`
}

type Controller struct {
	cfg   config.Config
	db    *gorm.DB
	redis *redis.Client
}

func NewController(cfg config.Config, db *gorm.DB, redisClient *redis.Client) *Controller {
	return &Controller{cfg: cfg, db: db, redis: redisClient}
}

func (c *Controller) Run(ctx context.Context) {
	c.evaluateAndStore(ctx)

	ticker := time.NewTicker(c.cfg.DegradeCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.evaluateAndStore(ctx)
		}
	}
}

func (c *Controller) evaluateAndStore(ctx context.Context) {
	kafkaLag, lagErr := KafkaConsumerLag(ctx, c.cfg.KafkaBrokers, c.cfg.KafkaTopicRequest, c.cfg.KafkaWorkerGroupID)
	pending, processing, countErr := taskBacklog(c.db)

	desiredLevel, reason := Evaluate(c.cfg, kafkaLag, pending)
	if lagErr != nil {
		reason = reason + "; kafka_lag_error=" + lagErr.Error()
	}
	if countErr != nil {
		reason = reason + "; mysql_count_error=" + countErr.Error()
	}

	oldState, _ := GetState(ctx, c.redis)
	level := c.applyHysteresis(ctx, oldState.Level, desiredLevel)
	if level != desiredLevel {
		reason = fmt.Sprintf("recovering_toward=%s; %s", desiredLevel, reason)
	}
	now := time.Now().UTC()
	lastChanged := oldState.LastLevelChanged
	if lastChanged.IsZero() || oldState.Level != level {
		lastChanged = now
		c.recordHistory(level, reason, kafkaLag)
	}

	state := State{
		Level:            level,
		Reason:           strings.TrimPrefix(reason, "; "),
		KafkaLag:         kafkaLag,
		PendingTasks:     pending,
		ProcessingTasks:  processing,
		UpdatedAt:        now,
		LastLevelChanged: lastChanged,
	}
	if err := SetState(ctx, c.redis, state); err != nil {
		log.Printf("set degrade state failed: %v", err)
	}
}

func (c *Controller) applyHysteresis(ctx context.Context, currentLevel, desiredLevel string) string {
	if rank(desiredLevel) >= rank(currentLevel) {
		_ = c.redis.Del(ctx, RecoverCandidateKey).Err()
		return desiredLevel
	}

	var candidate recoverCandidate
	if value, err := c.redis.Get(ctx, RecoverCandidateKey).Bytes(); err == nil {
		_ = json.Unmarshal(value, &candidate)
	}
	if candidate.Level == desiredLevel {
		candidate.Count++
	} else {
		candidate = recoverCandidate{Level: desiredLevel, Count: 1}
	}
	payload, _ := json.Marshal(candidate)
	_ = c.redis.Set(ctx, RecoverCandidateKey, payload, 5*c.cfg.DegradeCheckInterval).Err()
	if candidate.Count >= 2 {
		_ = c.redis.Del(ctx, RecoverCandidateKey).Err()
		return desiredLevel
	}
	return currentLevel
}

func rank(level string) int {
	switch level {
	case Level3:
		return 3
	case Level2:
		return 2
	case Level1:
		return 1
	default:
		return 0
	}
}

func Evaluate(cfg config.Config, kafkaLag, pending int64) (string, string) {
	level := Level0
	reasons := []string{}

	switch {
	case kafkaLag >= cfg.DegradeL3Lag || pending >= cfg.DegradeL3Pending:
		level = Level3
	case kafkaLag >= cfg.DegradeL2Lag || pending >= cfg.DegradeL2Pending:
		level = Level2
	case kafkaLag >= cfg.DegradeL1Lag || pending >= cfg.DegradeL1Pending:
		level = Level1
	}

	if kafkaLag >= cfg.DegradeL1Lag {
		reasons = append(reasons, fmt.Sprintf("kafka_lag=%d", kafkaLag))
	}
	if pending >= cfg.DegradeL1Pending {
		reasons = append(reasons, fmt.Sprintf("pending_tasks=%d", pending))
	}
	if len(reasons) == 0 {
		reasons = append(reasons, "system_normal")
	}
	return level, strings.Join(reasons, ", ")
}

func GetState(ctx context.Context, redisClient *redis.Client) (State, error) {
	value, err := redisClient.Get(ctx, StateKey).Bytes()
	if err != nil {
		if err == redis.Nil {
			now := time.Now().UTC()
			return State{Level: Level0, Reason: "system_normal", UpdatedAt: now, LastLevelChanged: now}, nil
		}
		return State{}, err
	}
	var state State
	if err := json.Unmarshal(value, &state); err != nil {
		return State{}, err
	}
	if state.Level == "" {
		state.Level = Level0
	}
	return state, nil
}

func SetState(ctx context.Context, redisClient *redis.Client, state State) error {
	payload, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return redisClient.Set(ctx, StateKey, payload, 0).Err()
}

func KafkaConsumerLag(ctx context.Context, brokers []string, topic string, groupID string) (int64, error) {
	if len(brokers) == 0 {
		return 0, fmt.Errorf("no kafka brokers configured")
	}
	client := &kafka.Client{
		Addr:    kafka.TCP(brokers[0]),
		Timeout: 5 * time.Second,
	}

	metadata, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return 0, err
	}
	if len(metadata.Topics) == 0 || len(metadata.Topics[0].Partitions) == 0 {
		return 0, fmt.Errorf("topic %s has no partitions", topic)
	}

	committed, err := client.ConsumerOffsets(ctx, kafka.TopicAndGroup{Topic: topic, GroupId: groupID})
	if err != nil {
		return 0, err
	}

	requests := make([]kafka.OffsetRequest, 0, len(metadata.Topics[0].Partitions))
	for _, partition := range metadata.Topics[0].Partitions {
		requests = append(requests, kafka.LastOffsetOf(partition.ID))
	}
	offsets, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{
		Topics: map[string][]kafka.OffsetRequest{
			topic: requests,
		},
	})
	if err != nil {
		return 0, err
	}

	var lag int64
	for _, partition := range offsets.Topics[topic] {
		if partition.Error != nil {
			return lag, partition.Error
		}
		consumerOffset := committed[partition.Partition]
		if consumerOffset < 0 {
			consumerOffset = 0
		}
		if partition.LastOffset > consumerOffset {
			lag += partition.LastOffset - consumerOffset
		}
	}
	return lag, nil
}

func taskBacklog(db *gorm.DB) (pending int64, processing int64, err error) {
	if err := db.Model(&model.MemeTask{}).Where("status IN ?", []string{model.TaskQueued, model.TaskPending}).Count(&pending).Error; err != nil {
		return 0, 0, err
	}
	if err := db.Model(&model.MemeTask{}).Where("status = ?", model.TaskProcessing).Count(&processing).Error; err != nil {
		return pending, 0, err
	}
	return pending, processing, nil
}

func (c *Controller) recordHistory(level, reason string, kafkaLag int64) {
	record := model.DegradeStateHistory{
		ID:        uuid.NewString(),
		Level:     level,
		Reason:    reason,
		KafkaLag:  kafkaLag,
		CreatedAt: time.Now().UTC(),
	}
	if err := c.db.Create(&record).Error; err != nil {
		log.Printf("record degrade history failed: %v", err)
	}
}
