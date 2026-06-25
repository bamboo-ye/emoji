package openrouter

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	"meme-generator/internal/config"
)

type Generator interface {
	GenerateImage(ctx context.Context, req GenerateRequest) (GenerateResult, error)
}

type GenerateRequest struct {
	TaskID      string
	Prompt      string
	Style       string
	IncludeText bool
	CaptionText string
}

type GenerateResult struct {
	AssetURL string
	Provider string
}

type Client struct {
	cfg    config.Config
	client *http.Client
}

func NewClient(cfg config.Config) *Client {
	return &Client{
		cfg: cfg,
		client: &http.Client{
			Timeout: 90 * time.Second,
		},
	}
}

func (c *Client) GenerateImage(ctx context.Context, req GenerateRequest) (GenerateResult, error) {
	if c.cfg.OpenRouterMock {
		return c.generateMock(req)
	}
	if c.cfg.OpenRouterAPIKey == "" {
		return GenerateResult{}, errors.New("OPENROUTER_API_KEY is required when OPENROUTER_MOCK=false")
	}
	if c.cfg.OpenRouterModel == "" {
		return GenerateResult{}, errors.New("OPENROUTER_MODEL is required when OPENROUTER_MOCK=false")
	}
	return c.generateViaImagesAPI(ctx, req)
}

func (c *Client) generateViaImagesAPI(ctx context.Context, req GenerateRequest) (GenerateResult, error) {
	prompt := buildPrompt(req)

	body := map[string]any{
		"model":  c.cfg.OpenRouterModel,
		"prompt": prompt,
		"size":   c.cfg.OpenRouterImageSize,
		"n":      1,
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return GenerateResult{}, err
	}

	endpoint := strings.TrimRight(c.cfg.OpenRouterBaseURL, "/") + "/images"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return GenerateResult{}, err
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.cfg.OpenRouterAPIKey)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("HTTP-Referer", c.cfg.OpenRouterSiteURL)
	httpReq.Header.Set("X-Title", c.cfg.OpenRouterAppName)
	httpReq.Header.Set("X-OpenRouter-Title", c.cfg.OpenRouterAppName)

	resp, err := c.client.Do(httpReq)
	if err != nil {
		return GenerateResult{}, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 20<<20))
	if err != nil {
		return GenerateResult{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return GenerateResult{}, fmt.Errorf("openrouter status=%d body=%s", resp.StatusCode, string(respBody))
	}

	var parsed struct {
		Data []struct {
			URL     string `json:"url"`
			B64JSON string `json:"b64_json"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return GenerateResult{}, err
	}
	if len(parsed.Data) == 0 {
		return GenerateResult{}, errors.New("openrouter returned no image data")
	}
	if parsed.Data[0].URL != "" {
		return GenerateResult{AssetURL: parsed.Data[0].URL, Provider: "openrouter"}, nil
	}
	if parsed.Data[0].B64JSON != "" {
		filename := fmt.Sprintf("%s.png", req.TaskID)
		if err := saveBase64(filepath.Join(c.cfg.ImageOutputDir, filename), parsed.Data[0].B64JSON); err != nil {
			return GenerateResult{}, err
		}
		return GenerateResult{AssetURL: c.cfg.PublicBaseURL + "/assets/" + filename, Provider: "openrouter"}, nil
	}
	return GenerateResult{}, errors.New("openrouter response missing url or b64_json")
}

func buildPrompt(req GenerateRequest) string {
	parts := []string{strings.TrimSpace(req.Prompt)}
	if style := strings.TrimSpace(req.Style); style != "" {
		parts = append(parts, "Style: "+style)
	}
	if req.IncludeText {
		caption := strings.TrimSpace(req.CaptionText)
		if caption != "" {
			parts = append(parts,
				"Text policy: include the following exact Chinese meme copy inside the image, and do not invent extra text: "+caption,
				"Render the copy as short, large, readable, bold, high-contrast text. Keep the rest of the image focused on the described scene.",
			)
		} else {
			parts = append(parts,
				"Text policy: include one concise, funny, large, readable Chinese meme caption inside the image that matches the scene. Keep text bold and high-contrast.",
			)
		}
	} else {
		parts = append(parts,
			"Text policy: do not include any text in the image. No Chinese or English characters, no captions, no speech bubbles, no UI labels, no logos, no watermark, no signature. Express the joke only through characters, facial expression, composition, and visual action.",
		)
	}
	return strings.Join(parts, "\n")
}

func (c *Client) generateMock(req GenerateRequest) (GenerateResult, error) {
	if err := os.MkdirAll(c.cfg.ImageOutputDir, 0o755); err != nil {
		return GenerateResult{}, err
	}
	filename := fmt.Sprintf("%s.svg", req.TaskID)
	path := filepath.Join(c.cfg.ImageOutputDir, filename)
	textLayer := `<circle cx="512" cy="512" r="190" fill="#F97316" opacity="0.9"/>
  <circle cx="438" cy="470" r="24" fill="#111827"/>
  <circle cx="586" cy="470" r="24" fill="#111827"/>
  <path d="M408 588 Q512 690 616 588" stroke="#111827" stroke-width="34" stroke-linecap="round" fill="none"/>`
	if req.IncludeText {
		title := html.EscapeString(firstNonEmpty(req.Style, "Meme"))
		prompt := html.EscapeString(firstNonEmpty(req.CaptionText, req.Prompt))
		textLayer = fmt.Sprintf(`<text x="512" y="258" font-family="Arial, Helvetica, sans-serif" font-size="72" font-weight="800" text-anchor="middle" fill="#111827">%s</text>
  <foreignObject x="160" y="340" width="704" height="360">
    <div xmlns="http://www.w3.org/1999/xhtml" style="font-family: Arial, Helvetica, sans-serif; font-size: 48px; line-height: 1.25; font-weight: 700; color: #111827; text-align: center; word-break: break-word;">%s</div>
  </foreignObject>
  <text x="512" y="812" font-family="Arial, Helvetica, sans-serif" font-size="34" font-weight="700" text-anchor="middle" fill="#4B5563">mock by meme-generator · %s</text>`, title, prompt, uuid.NewString()[:8])
	}
	content := fmt.Sprintf(`<svg xmlns="http://www.w3.org/2000/svg" width="1024" height="1024" viewBox="0 0 1024 1024">
  <defs>
    <linearGradient id="g" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0%%" stop-color="#8B5CF6"/>
      <stop offset="50%%" stop-color="#06B6D4"/>
      <stop offset="100%%" stop-color="#F97316"/>
    </linearGradient>
  </defs>
  <rect width="1024" height="1024" rx="64" fill="url(#g)"/>
  <rect x="80" y="116" width="864" height="792" rx="48" fill="rgba(255,255,255,0.88)"/>
  %s
</svg>`, textLayer)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return GenerateResult{}, err
	}
	return GenerateResult{AssetURL: c.cfg.PublicBaseURL + "/assets/" + filename, Provider: "mock"}, nil
}

func saveBase64(path string, value string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if idx := strings.Index(value, ","); idx >= 0 {
		value = value[idx+1:]
	}
	bytes, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return err
	}
	return os.WriteFile(path, bytes, 0o644)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}
