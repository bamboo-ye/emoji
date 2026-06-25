package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AppEnv            string
	HTTPAddr          string
	WorkerMetricsAddr string
	PublicBaseURL     string

	MySQLDSN      string
	RedisAddr     string
	RedisPassword string
	RedisDB       int
	KafkaBrokers  []string

	KafkaTopicRequest  string
	KafkaTopicResult   string
	KafkaWorkerGroupID string

	JWTSecret string

	OpenRouterMock      bool
	OpenRouterAPIKey    string
	OpenRouterBaseURL   string
	OpenRouterModel     string
	OpenRouterImageSize string
	OpenRouterSiteURL   string
	OpenRouterAppName   string

	ImageOutputDir string

	DegradeCheckInterval       time.Duration
	DegradeL1Lag               int64
	DegradeL2Lag               int64
	DegradeL3Lag               int64
	DegradeL1Pending           int64
	DegradeL2Pending           int64
	DegradeL3Pending           int64
	DegradeL1UserInflightLimit int64
	DegradeL2UserInflightLimit int64
}

func Load() Config {
	loadDotEnv(".env")
	return Config{
		AppEnv:            get("APP_ENV", "local"),
		HTTPAddr:          get("HTTP_ADDR", ":18081"),
		WorkerMetricsAddr: get("WORKER_METRICS_ADDR", ":18082"),
		PublicBaseURL:     strings.TrimRight(get("PUBLIC_BASE_URL", "http://localhost:18081"), "/"),

		MySQLDSN:      get("MYSQL_DSN", "meme:meme_pass@tcp(127.0.0.1:3308)/meme_generator?charset=utf8mb4&parseTime=true&loc=Local"),
		RedisAddr:     get("REDIS_ADDR", "127.0.0.1:6381"),
		RedisPassword: get("REDIS_PASSWORD", ""),
		RedisDB:       getInt("REDIS_DB", 0),
		KafkaBrokers:  splitCSV(get("KAFKA_BROKERS", "127.0.0.1:9094")),

		KafkaTopicRequest:  get("KAFKA_TOPIC_REQUEST", "meme.generate.request.v1"),
		KafkaTopicResult:   get("KAFKA_TOPIC_RESULT", "meme.generate.result.v1"),
		KafkaWorkerGroupID: get("KAFKA_WORKER_GROUP_ID", "meme-generator-workers"),

		JWTSecret: get("JWT_SECRET", "dev-secret-change-me"),

		OpenRouterMock:      getBool("OPENROUTER_MOCK", true),
		OpenRouterAPIKey:    get("OPENROUTER_API_KEY", ""),
		OpenRouterBaseURL:   strings.TrimRight(get("OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1"), "/"),
		OpenRouterModel:     get("OPENROUTER_MODEL", ""),
		OpenRouterImageSize: get("OPENROUTER_IMAGE_SIZE", "1024x1024"),
		OpenRouterSiteURL:   get("OPENROUTER_SITE_URL", "http://127.0.0.1:18081"),
		OpenRouterAppName:   get("OPENROUTER_APP_NAME", "Meme Generator"),

		ImageOutputDir: get("IMAGE_OUTPUT_DIR", "./data/generated"),

		DegradeCheckInterval:       getDuration("DEGRADE_CHECK_INTERVAL", 2*time.Second),
		DegradeL1Lag:               getInt64("DEGRADE_L1_LAG", 100),
		DegradeL2Lag:               getInt64("DEGRADE_L2_LAG", 500),
		DegradeL3Lag:               getInt64("DEGRADE_L3_LAG", 1000),
		DegradeL1Pending:           getInt64("DEGRADE_L1_PENDING", 20),
		DegradeL2Pending:           getInt64("DEGRADE_L2_PENDING", 100),
		DegradeL3Pending:           getInt64("DEGRADE_L3_PENDING", 500),
		DegradeL1UserInflightLimit: getInt64("DEGRADE_L1_USER_INFLIGHT_LIMIT", 3),
		DegradeL2UserInflightLimit: getInt64("DEGRADE_L2_USER_INFLIGHT_LIMIT", 1),
	}
}

func loadDotEnv(path string) {
	content, err := os.ReadFile(path)
	if err != nil {
		return
	}
	for _, rawLine := range strings.Split(string(content), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		if key == "" || os.Getenv(key) != "" {
			continue
		}
		value = strings.TrimSpace(value)
		value = strings.Trim(value, "\"'")
		_ = os.Setenv(key, value)
	}
}

func get(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func getInt(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func getInt64(key string, fallback int64) int64 {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func getDuration(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func getBool(key string, fallback bool) bool {
	value := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	if value == "" {
		return fallback
	}
	return value == "true" || value == "1" || value == "yes" || value == "y"
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
