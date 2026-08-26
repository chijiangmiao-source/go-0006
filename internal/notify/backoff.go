package notify

import "time"

func Backoff(attempt int) time.Duration {
	if attempt <= 0 {
		return time.Second
	}
	if attempt > 6 {
		attempt = 6
	}
	return time.Second << (attempt - 1)
}
