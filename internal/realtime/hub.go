package realtime

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

const (
	OfflineTTL = 7 * 24 * time.Hour
)

type Envelope struct {
	Type      string    `json:"type"`
	EventID   string    `json:"event_id"`
	TaskID    string    `json:"task_id"`
	UserID    string    `json:"user_id"`
	Status    string    `json:"status"`
	ResultURL string    `json:"result_url,omitempty"`
	Error     string    `json:"error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type Hub struct {
	mu        sync.RWMutex
	clients   map[string]map[*Client]struct{}
	redis     *redis.Client
	serverID  string
	upgrader  websocket.Upgrader
	writeWait time.Duration
}

type Client struct {
	hub    *Hub
	userID string
	conn   *websocket.Conn
	send   chan []byte
}

func NewHub(redisClient *redis.Client, serverID string) *Hub {
	return &Hub{
		clients:  map[string]map[*Client]struct{}{},
		redis:    redisClient,
		serverID: serverID,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool {
				return true
			},
		},
		writeWait: 10 * time.Second,
	}
}

func (h *Hub) ServeWS(c *gin.Context, userID string) {
	conn, err := h.upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Printf("upgrade websocket failed user=%s: %v", userID, err)
		return
	}

	client := &Client{
		hub:    h,
		userID: userID,
		conn:   conn,
		send:   make(chan []byte, 32),
	}
	h.register(c.Request.Context(), client)
	go client.writePump()
	h.FlushOfflineToClient(c.Request.Context(), userID, client)
	client.readPump()
}

func (h *Hub) SendToUser(ctx context.Context, userID string, payload []byte) bool {
	h.mu.RLock()
	clients := h.clients[userID]
	if len(clients) == 0 {
		h.mu.RUnlock()
		return false
	}

	sent := false
	for client := range clients {
		select {
		case client.send <- payload:
			sent = true
		default:
			go client.close()
		}
	}
	h.mu.RUnlock()
	return sent
}

func (h *Hub) StoreOffline(ctx context.Context, userID string, payload []byte) error {
	key := OfflineKey(userID)
	if err := h.redis.RPush(ctx, key, payload).Err(); err != nil {
		return err
	}
	return h.redis.Expire(ctx, key, OfflineTTL).Err()
}

func (h *Hub) FlushOfflineToClient(ctx context.Context, userID string, client *Client) {
	values, err := h.redis.LRange(ctx, OfflineKey(userID), 0, -1).Result()
	if err != nil && err != redis.Nil {
		log.Printf("flush offline query failed user=%s: %v", userID, err)
		return
	}
	for _, value := range values {
		select {
		case client.send <- []byte(value):
		default:
			log.Printf("flush offline channel full user=%s", userID)
			return
		}
	}
}

func (h *Hub) RemoveOfflineEvent(ctx context.Context, userID string, eventID string) error {
	key := OfflineKey(userID)
	values, err := h.redis.LRange(ctx, key, 0, -1).Result()
	if err != nil {
		return err
	}
	for _, value := range values {
		var envelope Envelope
		if err := json.Unmarshal([]byte(value), &envelope); err != nil {
			continue
		}
		if envelope.EventID == eventID {
			if err := h.redis.LRem(ctx, key, 1, value).Err(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (h *Hub) OnlineCount(userID string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients[userID])
}

func OfflineKey(userID string) string {
	return "offline:user:" + userID
}

func PresenceKey(userID string) string {
	return "presence:user:" + userID
}

func DedupeKey(eventID string) string {
	return "delivery:dedupe:" + eventID
}

func (h *Hub) register(ctx context.Context, client *Client) {
	h.mu.Lock()
	if h.clients[client.userID] == nil {
		h.clients[client.userID] = map[*Client]struct{}{}
	}
	h.clients[client.userID][client] = struct{}{}
	h.mu.Unlock()

	if err := h.redis.Set(ctx, PresenceKey(client.userID), h.serverID, time.Hour).Err(); err != nil {
		log.Printf("set presence failed user=%s: %v", client.userID, err)
	}
}

func (h *Hub) unregister(ctx context.Context, client *Client) {
	h.mu.Lock()
	if clients := h.clients[client.userID]; clients != nil {
		delete(clients, client)
		close(client.send)
		if len(clients) == 0 {
			delete(h.clients, client.userID)
		}
	}
	remaining := len(h.clients[client.userID])
	h.mu.Unlock()

	if remaining == 0 {
		if err := h.redis.Del(ctx, PresenceKey(client.userID)).Err(); err != nil {
			log.Printf("delete presence failed user=%s: %v", client.userID, err)
		}
	}
}

func (c *Client) readPump() {
	defer c.close()
	for {
		if _, _, err := c.conn.ReadMessage(); err != nil {
			return
		}
	}
}

func (c *Client) writePump() {
	for payload := range c.send {
		_ = c.conn.SetWriteDeadline(time.Now().Add(c.hub.writeWait))
		if err := c.conn.WriteMessage(websocket.TextMessage, payload); err != nil {
			return
		}
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(c.hub.writeWait))
	_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
}

func (c *Client) close() {
	c.hub.unregister(context.Background(), c)
	_ = c.conn.Close()
}
