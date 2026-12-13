package middleware

import (
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

type loginRateLimiter struct {
	mu       sync.Mutex
	attempts map[string][]time.Time
	limit    int
	window   time.Duration
	now      func() time.Time
}

// LoginRateLimit limits login requests per direct peer without trusting forwarded headers.
func LoginRateLimit(limit int, window time.Duration) gin.HandlerFunc {
	limiter := &loginRateLimiter{attempts: make(map[string][]time.Time), limit: limit, window: window, now: time.Now}
	return limiter.middleware
}

func (l *loginRateLimiter) middleware(c *gin.Context) {
	if l.limit < 1 || l.window <= 0 {
		c.Next()
		return
	}
	now := l.now()
	peer := c.Request.RemoteAddr
	if host, _, err := net.SplitHostPort(peer); err == nil {
		peer = host
	}
	peer = strings.TrimSpace(peer)

	l.mu.Lock()
	for key, timestamps := range l.attempts {
		kept := timestamps[:0]
		for _, at := range timestamps {
			if now.Sub(at) < l.window {
				kept = append(kept, at)
			}
		}
		if len(kept) == 0 {
			delete(l.attempts, key)
		} else {
			l.attempts[key] = kept
		}
	}
	if len(l.attempts[peer]) >= l.limit {
		retryAfter := int(l.attempts[peer][0].Add(l.window).Sub(now).Seconds())
		if retryAfter < 1 {
			retryAfter = 1
		}
		l.mu.Unlock()
		c.Header("Retry-After", strconv.Itoa(retryAfter))
		c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{"error": "Too many login attempts"})
		return
	}
	if _, exists := l.attempts[peer]; !exists && len(l.attempts) >= 4096 {
		var oldestPeer string
		var oldest time.Time
		for key, timestamps := range l.attempts {
			if len(timestamps) > 0 && (oldestPeer == "" || timestamps[len(timestamps)-1].Before(oldest)) {
				oldestPeer, oldest = key, timestamps[len(timestamps)-1]
			}
		}
		delete(l.attempts, oldestPeer)
	}
	l.attempts[peer] = append(l.attempts[peer], now)
	l.mu.Unlock()
	c.Next()
}
