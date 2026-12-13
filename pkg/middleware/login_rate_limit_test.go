package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestLoginRateLimitNormalBoundaryAndExpiry(t *testing.T) {
	gin.SetMode(gin.TestMode)
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	limiter := &loginRateLimiter{attempts: make(map[string][]time.Time), limit: 2, window: time.Minute, now: func() time.Time { return now }}
	router := gin.New()
	router.POST("/login", limiter.middleware, func(c *gin.Context) { c.Status(http.StatusUnauthorized) })

	post := func(peer string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/login", nil)
		req.RemoteAddr = peer
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		return response
	}

	if got := post("192.0.2.1:1000").Code; got != http.StatusUnauthorized {
		t.Fatalf("first failure status = %d, want 401", got)
	}
	if got := post("192.0.2.1:1001").Code; got != http.StatusUnauthorized {
		t.Fatalf("second failure status = %d, want 401", got)
	}
	limited := post("192.0.2.1:1002")
	if limited.Code != http.StatusTooManyRequests || limited.Header().Get("Retry-After") != "60" {
		t.Fatalf("limit response = %d, Retry-After %q; want 429 and 60", limited.Code, limited.Header().Get("Retry-After"))
	}
	if got := post("192.0.2.2:1000").Code; got != http.StatusUnauthorized {
		t.Fatalf("different peer status = %d, want 401", got)
	}

	now = now.Add(time.Minute)
	if got := post("192.0.2.1:1000").Code; got != http.StatusUnauthorized {
		t.Fatalf("request after expiry status = %d, want 401", got)
	}
}
