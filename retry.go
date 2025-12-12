package kafkawrapper

import (
	"context"
	"log/slog"
	"time"

	"github.com/IBM/sarama"
)

type RetryConfig struct {
	MaxRetries     int
	BaseDelay      time.Duration
	MaxDelay       time.Duration
	RetryCondition func(error) bool
}

// WrapWithRetryBackoffHandler wraps a MessageHandler with retry and backoff logic
func WrapWithRetryBackoffHandler(handler MessageHandler[*sarama.ConsumerMessage],
	cfg RetryConfig) MessageHandler[*sarama.ConsumerMessage] {
	return func(ctx context.Context, msg *sarama.ConsumerMessage) error {
		return RetryWithBackoff(
			cfg, func() error {
				return handler(ctx, msg)
			},
		)
	}
}

func RetryWithBackoff(cfg RetryConfig, handler func() error) error {
	for retryCount := 0; retryCount <= cfg.MaxRetries; retryCount++ {
		err := handler()
		if err == nil {
			return nil
		}

		if cfg.RetryCondition != nil && !cfg.RetryCondition(err) {
			return nil
		}

		if retryCount == cfg.MaxRetries {
			slog.Warn(
				"[RetryWithBackoff] message exceeded max retries, marking as processed",
				"error", err,
				"max_retries", cfg.MaxRetries,
			)
			return nil
		}

		backoff := calculateBackoff(retryCount, cfg.BaseDelay, cfg.MaxDelay)
		slog.Info(
			"[RetryWithBackoff] retrying operation with backoff",
			"retry_count", retryCount+1,
			"backoff", backoff,
		)

		time.Sleep(backoff)
	}

	return nil
}

func calculateBackoff(retryCount int, baseDelay, maxDelay time.Duration) time.Duration {
	if retryCount < 0 {
		retryCount = 0
	}

	backoff := baseDelay * time.Duration(1<<retryCount)
	if backoff > maxDelay {
		return maxDelay
	}
	return backoff
}
