package handler

import (
	"sync"
	"time"
)

// rateLimiter — счётчик запросов на пользователя в скользящем окне.
//
// Защищает не от сотрудников, а от цикла в коде фронта: токены оплачиваются
// по факту, поэтому бесконечный retry способен вычерпать баланс за ночь.
//
// ponytail: состояние в памяти, поэтому лимит считается на каждый экземпляр
// сервиса отдельно и сбрасывается при перезапуске. Сейчас контейнер один,
// а если появится второй — переносить счётчик в Redis.
type rateLimiter struct {
	mu        sync.Mutex
	hits      map[int64][]time.Time
	limit     int
	window    time.Duration
	nextSweep time.Time
}

func newRateLimiter(limit int, window time.Duration) *rateLimiter {
	return &rateLimiter{
		hits:   make(map[int64][]time.Time),
		limit:  limit,
		window: window,
	}
}

// allow регистрирует попытку и сообщает, вписывается ли она в лимит.
func (l *rateLimiter) allow(userID int64) bool {
	if l.limit <= 0 {
		return true
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	deadline := now.Add(-l.window)

	if !now.Before(l.nextSweep) {
		for id, hits := range l.hits {
			if len(hits) == 0 || !hits[len(hits)-1].After(deadline) {
				delete(l.hits, id)
			}
		}
		l.nextSweep = now.Add(l.window)
	}

	fresh := l.hits[userID][:0]
	for _, hit := range l.hits[userID] {
		if hit.After(deadline) {
			fresh = append(fresh, hit)
		}
	}

	if len(fresh) >= l.limit {
		l.hits[userID] = fresh
		return false
	}

	l.hits[userID] = append(fresh, now)
	return true
}
