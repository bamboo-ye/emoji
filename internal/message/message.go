package message

import "time"

type GenerateRequest struct {
	EventID     string    `json:"event_id"`
	TaskID      string    `json:"task_id"`
	UserID      string    `json:"user_id"`
	Prompt      string    `json:"prompt"`
	Style       string    `json:"style,omitempty"`
	IncludeText bool      `json:"include_text"`
	CaptionText string    `json:"caption_text,omitempty"`
	Attempt     int       `json:"attempt"`
	TraceID     string    `json:"trace_id"`
	CreateAt    time.Time `json:"created_at"`
}

type GenerateResult struct {
	EventID   string    `json:"event_id"`
	TaskID    string    `json:"task_id"`
	UserID    string    `json:"user_id"`
	Status    string    `json:"status"`
	ResultURL string    `json:"result_url,omitempty"`
	Error     string    `json:"error,omitempty"`
	TraceID   string    `json:"trace_id"`
	CreateAt  time.Time `json:"created_at"`
}
