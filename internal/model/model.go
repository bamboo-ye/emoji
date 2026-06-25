package model

import "time"

const (
	TaskPending    = "PENDING"
	TaskQueued     = "QUEUED"
	TaskProcessing = "PROCESSING"
	TaskSucceeded  = "SUCCEEDED"
	TaskFailed     = "FAILED"
	TaskDegraded   = "DEGRADED"
	TaskCancelled  = "CANCELLED"
)

const (
	DeliveryStoredOffline   = "STORED_OFFLINE"
	DeliveryDeliveredOnline = "DELIVERED_ONLINE"
	DeliveryAcked           = "ACKED"
)

type User struct {
	ID           string    `gorm:"type:char(36);primaryKey" json:"id"`
	Email        string    `gorm:"type:varchar(255);uniqueIndex;not null" json:"email"`
	PasswordHash string    `gorm:"type:varchar(255);not null" json:"-"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type MemeTask struct {
	ID              string     `gorm:"type:char(36);primaryKey" json:"id"`
	UserID          string     `gorm:"type:char(36);index;uniqueIndex:uk_meme_tasks_user_request,priority:1;not null" json:"user_id"`
	Prompt          string     `gorm:"type:text;not null" json:"prompt"`
	Style           string     `gorm:"type:varchar(64);not null;default:''" json:"style"`
	ClientRequestID string     `gorm:"type:varchar(128);uniqueIndex:uk_meme_tasks_user_request,priority:2" json:"request_id,omitempty"`
	Status          string     `gorm:"type:varchar(32);index;not null" json:"status"`
	DegradeLevel    string     `gorm:"type:varchar(16);not null;default:'L0'" json:"degrade_level"`
	Attempt         int        `gorm:"not null;default:0" json:"attempt"`
	ResultURL       string     `gorm:"type:text" json:"result_url,omitempty"`
	ErrorMessage    string     `gorm:"type:text" json:"error_message,omitempty"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	CompletedAt     *time.Time `json:"completed_at,omitempty"`
	CreatedAt       time.Time  `gorm:"index" json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

type MemeResult struct {
	ID        string    `gorm:"type:char(36);primaryKey" json:"id"`
	TaskID    string    `gorm:"type:char(36);uniqueIndex:uk_meme_results_task;not null" json:"task_id"`
	UserID    string    `gorm:"type:char(36);index;not null" json:"user_id"`
	AssetURL  string    `gorm:"type:text;not null" json:"asset_url"`
	Provider  string    `gorm:"type:varchar(64);not null" json:"provider"`
	CreatedAt time.Time `json:"created_at"`
}

type OutboxEvent struct {
	ID          string     `gorm:"type:char(36);primaryKey" json:"id"`
	Topic       string     `gorm:"type:varchar(128);index;not null" json:"topic"`
	MessageKey  string     `gorm:"type:varchar(128);not null" json:"message_key"`
	Payload     []byte     `gorm:"type:json;not null" json:"payload"`
	PublishedAt *time.Time `gorm:"index" json:"published_at,omitempty"`
	LastError   string     `gorm:"type:text" json:"last_error,omitempty"`
	CreatedAt   time.Time  `gorm:"index" json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

type DeliveryRecord struct {
	ID        string    `gorm:"type:char(36);primaryKey" json:"id"`
	EventID   string    `gorm:"type:char(36);uniqueIndex;not null" json:"event_id"`
	UserID    string    `gorm:"type:char(36);index;not null" json:"user_id"`
	TaskID    string    `gorm:"type:char(36);index;not null" json:"task_id"`
	Status    string    `gorm:"type:varchar(32);not null" json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type DegradeStateHistory struct {
	ID        string    `gorm:"type:char(36);primaryKey" json:"id"`
	Level     string    `gorm:"type:varchar(16);not null" json:"level"`
	Reason    string    `gorm:"type:text;not null" json:"reason"`
	KafkaLag  int64     `gorm:"not null;default:0" json:"kafka_lag"`
	CreatedAt time.Time `json:"created_at"`
}
