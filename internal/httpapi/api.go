package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"meme-generator/internal/auth"
	"meme-generator/internal/config"
	"meme-generator/internal/degrade"
	"meme-generator/internal/message"
	"meme-generator/internal/metrics"
	"meme-generator/internal/model"
	"meme-generator/internal/realtime"
)

type API struct {
	cfg   config.Config
	db    *gorm.DB
	redis *redis.Client
	hub   *realtime.Hub
}

type registerRequest struct {
	Email    string `json:"email" binding:"required,email"`
	Password string `json:"password" binding:"required,min=8"`
}

type loginRequest struct {
	Email    string `json:"email" binding:"required,email"`
	Password string `json:"password" binding:"required"`
}

type createMemeRequest struct {
	Prompt      string `json:"prompt" binding:"required,min=1,max=2000"`
	Style       string `json:"style" binding:"max=64"`
	IncludeText *bool  `json:"include_text"`
	CaptionText string `json:"caption_text" binding:"max=120"`
	RequestID   string `json:"request_id" binding:"max=128"`
}

func (api *API) register(c *gin.Context) {
	var req registerRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	hash, err := auth.HashPassword(req.Password)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "hash password failed"})
		return
	}

	user := model.User{
		ID:           uuid.NewString(),
		Email:        strings.ToLower(strings.TrimSpace(req.Email)),
		PasswordHash: hash,
	}
	if err := api.db.Create(&user).Error; err != nil {
		c.JSON(http.StatusConflict, gin.H{"error": "email already exists"})
		return
	}

	token, err := auth.NewToken(api.cfg.JWTSecret, user.ID, user.Email)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "create token failed"})
		return
	}
	c.JSON(http.StatusCreated, gin.H{"token": token, "user": user})
}

func (api *API) login(c *gin.Context) {
	var req loginRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	var user model.User
	if err := api.db.Where("email = ?", strings.ToLower(strings.TrimSpace(req.Email))).First(&user).Error; err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid email or password"})
		return
	}
	if !auth.CheckPassword(user.PasswordHash, req.Password) {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid email or password"})
		return
	}
	token, err := auth.NewToken(api.cfg.JWTSecret, user.ID, user.Email)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "create token failed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"token": token, "user": user})
}

func (api *API) createMeme(c *gin.Context) {
	userID := mustUserID(c)
	var req createMemeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	requestID := firstNonEmpty(strings.TrimSpace(req.RequestID), strings.TrimSpace(c.GetHeader("Idempotency-Key")), strings.TrimSpace(c.GetHeader("X-Idempotency-Key")))
	if len(requestID) > 128 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "request_id/idempotency key must be at most 128 characters"})
		return
	}
	if requestID != "" {
		var existing model.MemeTask
		if err := api.db.Where("user_id = ? AND client_request_id = ?", userID, requestID).First(&existing).Error; err == nil {
			api.respondTaskAccepted(c, existing, "", true)
			return
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "query idempotent task failed"})
			return
		}
	}

	degradeState, err := degrade.GetState(c.Request.Context(), api.redis)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "query degrade state failed"})
		return
	}
	if degradeState.Level == degrade.Level3 {
		metrics.IncCreateRejected()
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error":         "system overloaded, please retry later",
			"status":        model.TaskDegraded,
			"degrade_level": degradeState.Level,
			"reason":        degradeState.Reason,
		})
		return
	}
	if limit := api.userInflightLimit(degradeState.Level); limit > 0 {
		var inflight int64
		if err := api.db.Model(&model.MemeTask{}).Where("user_id = ? AND status IN ?", userID, []string{model.TaskQueued, model.TaskPending, model.TaskProcessing}).Count(&inflight).Error; err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "query user inflight tasks failed"})
			return
		}
		if inflight >= limit {
			metrics.IncCreateRejected()
			c.JSON(http.StatusTooManyRequests, gin.H{
				"error":          "too many in-flight generation tasks under current degrade level",
				"degrade_level":  degradeState.Level,
				"inflight":       inflight,
				"inflight_limit": limit,
			})
			return
		}
	}

	now := time.Now().UTC()
	taskID := uuid.NewString()
	prompt := strings.TrimSpace(req.Prompt)
	style := strings.TrimSpace(req.Style)
	includeText := true
	if req.IncludeText != nil {
		includeText = *req.IncludeText
	}
	captionText := strings.TrimSpace(req.CaptionText)
	if !includeText {
		captionText = ""
	}
	if degradeState.Level == degrade.Level2 {
		prompt = truncateRunes(prompt, 500)
		if style == "" {
			style = "fast-meme"
		} else {
			style = truncateRunes(style, 32)
		}
	}
	event := message.GenerateRequest{
		EventID:     uuid.NewString(),
		TaskID:      taskID,
		UserID:      userID,
		Prompt:      prompt,
		Style:       style,
		IncludeText: includeText,
		CaptionText: captionText,
		Attempt:     1,
		TraceID:     uuid.NewString(),
		CreateAt:    now,
	}
	payload, err := json.Marshal(event)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "marshal event failed"})
		return
	}

	task := model.MemeTask{
		ID:              taskID,
		UserID:          userID,
		Prompt:          event.Prompt,
		Style:           event.Style,
		Status:          model.TaskQueued,
		DegradeLevel:    degradeState.Level,
		Attempt:         1,
		ClientRequestID: requestID,
	}
	outboxEvent := model.OutboxEvent{
		ID:         event.EventID,
		Topic:      api.cfg.KafkaTopicRequest,
		MessageKey: taskID,
		Payload:    payload,
	}

	err = api.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(&task).Error; err != nil {
			return err
		}
		return tx.Create(&outboxEvent).Error
	})
	if err != nil {
		if requestID != "" {
			var existing model.MemeTask
			if findErr := api.db.Where("user_id = ? AND client_request_id = ?", userID, requestID).First(&existing).Error; findErr == nil {
				api.respondTaskAccepted(c, existing, degradeState.Reason, true)
				return
			}
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "create task failed"})
		return
	}

	metrics.IncCreateAccepted()
	api.respondTaskAccepted(c, task, degradeState.Reason, false)
}

func (api *API) respondTaskAccepted(c *gin.Context, task model.MemeTask, degradeReason string, idempotent bool) {
	c.JSON(http.StatusAccepted, gin.H{
		"task_id":                task.ID,
		"status":                 task.Status,
		"degrade_level":          task.DegradeLevel,
		"degrade_reason":         degradeReason,
		"estimated_wait_seconds": 15,
		"request_id":             task.ClientRequestID,
		"idempotent":             idempotent,
	})
}

func (api *API) getMeme(c *gin.Context) {
	userID := mustUserID(c)
	var task model.MemeTask
	if err := api.db.Where("id = ? AND user_id = ?", c.Param("id"), userID).First(&task).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "query task failed"})
		return
	}
	c.JSON(http.StatusOK, task)
}

func (api *API) listMemes(c *gin.Context) {
	userID := mustUserID(c)
	var tasks []model.MemeTask
	if err := api.db.Where("user_id = ?", userID).Order("created_at DESC").Limit(50).Find(&tasks).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "query tasks failed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": tasks})
}

func (api *API) websocket(c *gin.Context) {
	raw := strings.TrimSpace(c.Query("token"))
	if raw == "" {
		header := c.GetHeader("Authorization")
		raw = strings.TrimSpace(strings.TrimPrefix(header, "Bearer "))
		if raw == header {
			raw = ""
		}
	}
	if raw == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "missing token"})
		return
	}
	claims, err := auth.ParseToken(api.cfg.JWTSecret, raw)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid token"})
		return
	}
	api.hub.ServeWS(c, claims.UserID)
}

func (api *API) ackDelivery(c *gin.Context) {
	userID := mustUserID(c)
	eventID := strings.TrimSpace(c.Param("event_id"))
	if eventID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing event_id"})
		return
	}

	var record model.DeliveryRecord
	if err := api.db.Where("event_id = ? AND user_id = ?", eventID, userID).First(&record).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "delivery not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "query delivery failed"})
		return
	}

	if err := api.hub.RemoveOfflineEvent(c.Request.Context(), userID, eventID); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "remove offline delivery failed"})
		return
	}
	if err := api.db.Model(&model.DeliveryRecord{}).Where("event_id = ? AND user_id = ?", eventID, userID).Update("status", model.DeliveryAcked).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "ack delivery failed"})
		return
	}
	metrics.IncDeliveryAcked()
	c.JSON(http.StatusOK, gin.H{"event_id": eventID, "status": model.DeliveryAcked})
}

func (api *API) systemStatus(c *gin.Context) {
	state, err := degrade.GetState(c.Request.Context(), api.redis)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "query degrade state failed"})
		return
	}
	var recent []model.DegradeStateHistory
	if err := api.db.Order("created_at DESC").Limit(10).Find(&recent).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "query degrade history failed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"degrade": state,
		"history": recent,
	})
}

func (api *API) live(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (api *API) ready(c *gin.Context) {
	sqlDB, err := api.db.DB()
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "db_error"})
		return
	}
	if err := sqlDB.PingContext(c.Request.Context()); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "db_unavailable", "error": err.Error()})
		return
	}
	if err := api.redis.Ping(c.Request.Context()).Err(); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "redis_unavailable", "error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}

func (api *API) metrics(c *gin.Context) {
	state, err := degrade.GetState(c.Request.Context(), api.redis)
	if err != nil {
		c.String(http.StatusOK, "# degrade_state_unavailable 1\n")
		return
	}
	c.String(http.StatusOK, metrics.FormatPrometheus(
		state.Level,
		state.KafkaLag,
		state.PendingTasks,
		state.ProcessingTasks,
	))
}

func (api *API) authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		header := c.GetHeader("Authorization")
		raw := strings.TrimSpace(strings.TrimPrefix(header, "Bearer "))
		if raw == "" || raw == header {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "missing bearer token"})
			c.Abort()
			return
		}
		claims, err := auth.ParseToken(api.cfg.JWTSecret, raw)
		if err != nil {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid token"})
			c.Abort()
			return
		}
		c.Set("user_id", claims.UserID)
		c.Set("email", claims.Email)
		c.Next()
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func mustUserID(c *gin.Context) string {
	value, _ := c.Get("user_id")
	userID, _ := value.(string)
	return userID
}

func withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, 5*time.Second)
}

func (api *API) userInflightLimit(level string) int64 {
	switch level {
	case degrade.Level1:
		return api.cfg.DegradeL1UserInflightLimit
	case degrade.Level2:
		return api.cfg.DegradeL2UserInflightLimit
	default:
		return 0
	}
}

func truncateRunes(value string, limit int) string {
	runes := []rune(value)
	if len(runes) <= limit {
		return value
	}
	return string(runes[:limit])
}
