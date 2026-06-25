package httpapi

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"meme-generator/internal/config"
	"meme-generator/internal/realtime"
)

func NewRouter(cfg config.Config, db *gorm.DB, redisClient *redis.Client, hub *realtime.Hub) http.Handler {
	if cfg.AppEnv == "prod" {
		gin.SetMode(gin.ReleaseMode)
	}

	api := &API{cfg: cfg, db: db, redis: redisClient, hub: hub}
	router := gin.New()
	router.Use(gin.LoggerWithFormatter(func(param gin.LogFormatterParams) string {
		path := param.Path
		if idx := strings.Index(path, "?"); idx >= 0 {
			path = path[:idx]
		}
		return fmt.Sprintf("[GIN] %s | %3d | %13v | %15s | %-7s %s\n",
			param.TimeStamp.Format("2006/01/02 - 15:04:05"),
			param.StatusCode,
			param.Latency,
			param.ClientIP,
			param.Method,
			path,
		)
	}), gin.Recovery())

	router.StaticFile("/", "web/index.html")
	router.StaticFile("/app", "web/index.html")
	router.Static("/assets", cfg.ImageOutputDir)
	router.GET("/health/live", api.live)
	router.GET("/health/ready", api.ready)
	router.GET("/metrics", api.metrics)

	v1 := router.Group("/api/v1")
	v1.POST("/auth/register", api.register)
	v1.POST("/auth/login", api.login)
	v1.GET("/ws", api.websocket)

	authed := v1.Group("")
	authed.Use(api.authMiddleware())
	authed.POST("/memes", api.createMeme)
	authed.GET("/memes", api.listMemes)
	authed.GET("/memes/:id", api.getMeme)
	authed.POST("/deliveries/:event_id/ack", api.ackDelivery)
	authed.GET("/admin/system-status", api.systemStatus)

	return router
}
