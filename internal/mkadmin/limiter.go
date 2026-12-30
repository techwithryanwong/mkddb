package mkadmin

import (
	"sync"
	"time"
)

type loginAttempt struct {
	fails       int
	firstFail   time.Time
	lockedUntil time.Time
}

// LoginLimiter tracks failed login attempts and temporarily locks keys.
type LoginLimiter struct {
	mu      sync.Mutex
	max     int
	window  time.Duration
	lockout time.Duration
	now     func() time.Time
	state   map[string]*loginAttempt
}

// NewLoginLimiter returns a limiter allowing max failures per window before
// locking the key for lockout.
func NewLoginLimiter(max int, window, lockout time.Duration) *LoginLimiter {
	if max <= 0 {
		max = 5
	}
	if window <= 0 {
		window = 15 * time.Minute
	}
	if lockout <= 0 {
		lockout = 5 * time.Minute
	}
	return &LoginLimiter{
		max:     max,
		window:  window,
		lockout: lockout,
		now:     time.Now,
		state:   map[string]*loginAttempt{},
	}
}

// SetClock overrides the limiter's clock (tests).
func (l *LoginLimiter) SetClock(fn func() time.Time) {
	if l == nil || fn == nil {
		return
	}
	l.mu.Lock()
	l.now = fn
	l.mu.Unlock()
}

// Locked returns the remaining lock duration for key, or 0 if not locked.
func (l *LoginLimiter) Locked(key string) time.Duration {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	a := l.state[key]
	if a == nil {
		return 0
	}
	if now.Before(a.lockedUntil) {
		return a.lockedUntil.Sub(now)
	}
	if !a.lockedUntil.IsZero() {
		// Lockout expired; reset state.
		delete(l.state, key)
		return 0
	}
	if now.Sub(a.firstFail) > l.window {
		delete(l.state, key)
	}
	return 0
}

// Fail records one failed attempt for key.
func (l *LoginLimiter) Fail(key string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	a := l.state[key]
	if a == nil {
		a = &loginAttempt{firstFail: now}
		l.state[key] = a
	}
	if now.Sub(a.firstFail) > l.window {
		a.fails = 0
		a.firstFail = now
		a.lockedUntil = time.Time{}
	}
	a.fails++
	if a.fails >= l.max {
		a.lockedUntil = now.Add(l.lockout)
		a.fails = 0
		a.firstFail = now
	}
}

// Reset clears failures for key after a successful login.
func (l *LoginLimiter) Reset(key string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	delete(l.state, key)
	l.mu.Unlock()
}
