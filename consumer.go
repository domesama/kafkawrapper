package kafkawrapper

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var _ ConsumerGroup = (*csmGroup)(nil)

type consumerGroupStatus int32

const (
	consumerGroupStatusRunning    consumerGroupStatus = 1
	consumerGroupStatusTerminated consumerGroupStatus = 2
)

type csmGroup struct {
	cfg                        KafkaConfig
	topic                      string
	consumerGroupName          string
	saramaConsumerGroupHandler sarama.ConsumerGroupHandler

	ignoreOldMessage bool

	client sarama.ConsumerGroup

	// below variables are for OnMessage method
	wg         sync.WaitGroup
	status     consumerGroupStatus
	cancelFunc context.CancelFunc
}

func createConsumerGroup(
	cfg KafkaConfig,
	topic string,
	consumerGroupName string,
	saramaConsumerGroupHandler sarama.ConsumerGroupHandler,
	ignoreOldMessage bool,
) (*csmGroup, error) {
	saramaCfg := cfg.ToSaramaConfig()
	if ignoreOldMessage {
		saramaCfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	} else {
		saramaCfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	}
	// Make unique client id by adding the consumer group id as a suffix
	cfg.ClientID = fmt.Sprintf("%s-%s", cfg.ClientID, consumerGroupName)

	if cfg.MetricsDisabled {
		// disable go-metrics
		disableMetric()
	}

	client, err := sarama.NewConsumerGroup(cfg.BootstrapServers, consumerGroupName, saramaCfg)
	if err != nil {
		return nil, fmt.Errorf("error creating consumer group %w", err)
	}

	// Prevent deadlock caused by enabling the return channel
	go receiveUntilClose(
		client.Errors(), func(e error) {
			slog.Error(
				"consume message error",
				"error", e,
				"topic", topic,
				"consumer_group", consumerGroupName,
			)
		},
	)

	return &csmGroup{
		cfg:                        cfg,
		topic:                      topic,
		consumerGroupName:          consumerGroupName,
		saramaConsumerGroupHandler: saramaConsumerGroupHandler,

		ignoreOldMessage: ignoreOldMessage,

		client: client,
	}, nil
}

func (c *csmGroup) Start() error {
	if c.IsRunning() {
		return fmt.Errorf("consumer %s %s have already been running", c.topic, c.consumerGroupName)
	}

	ctxWithCancel, cancelFunc := context.WithCancel(context.Background())
	c.cancelFunc = cancelFunc

	c.status = consumerGroupStatusRunning
	c.wg.Add(1)
	go func() {
		defer func() {
			c.wg.Done()
			cancelFunc()
			c.status = consumerGroupStatusTerminated
		}()
		c.runSaramaConsumer(ctxWithCancel)
	}()

	return nil
}

func (c *csmGroup) runSaramaConsumer(ctx context.Context) {
	var retryCounter counter

	saramaConsumerGroupHandlerWithRetryCounter := saramaConsumerWithRetryCounter{
		handler:      c.saramaConsumerGroupHandler,
		retryCounter: &retryCounter,
	}

	var cgErr error
	for {
		// always check for context.Canceled first
		if err := ctx.Err(); err != nil {
			if !errors.Is(err, context.Canceled) {
				cgErr = err
			}
			break
		}
		if cgErr != nil {
			if errors.Is(cgErr, sarama.ErrClosedConsumerGroup) {
				break
			}

			retryCounter.Inc()
			if retryCounter.Count() > c.cfg.ConsumerGroupMaxRetry {
				break
			}
			time.Sleep(time.Duration(retryCounter.Count()) * time.Second)
			slog.Warn(
				"retry connecting to kafka",
				"error", cgErr,
				"topic", c.topic,
				"consumer_group", c.consumerGroupName,
				"retry_count", retryCounter.Count(),
			)
			continue
		}
		cgErr = c.client.Consume(ctx, []string{c.topic}, &saramaConsumerGroupHandlerWithRetryCounter)
	}

	if cgErr != nil {
		slog.Error(
			"error during consume message",
			"error", cgErr,
			"topic", c.topic,
			"consumer_group", c.consumerGroupName,
		)
	}
}

func (c *csmGroup) Close() {
	c.cancelFunc()
	c.wg.Wait()
	err := c.client.Close()
	if err != nil {
		slog.Error(
			"error closing consumer",
			"error", err,
			"topic", c.topic,
			"consumer_group", c.consumerGroupName,
		)
	}
}

func (c *csmGroup) IsRunning() bool {
	return c.status == consumerGroupStatusRunning
}

func (c *csmGroup) Health() error {
	if !c.IsRunning() {
		return fmt.Errorf("consumer %s %s is not running", c.topic, c.consumerGroupName)
	}
	return nil
}

type csmGrpHandler struct {
	cfg               KafkaConfig
	topic             string
	consumerGroupName string
	handler           MessageHandler[*sarama.ConsumerMessage]

	consumerProcessDuration metric.Int64Histogram
	e2eProcessDuration      metric.Int64Histogram
	attrs                   []attribute.KeyValue
}

func createSaramaConsumerGroupHandler(topic string, consumerGroupName string,
	handler MessageHandler[*sarama.ConsumerMessage]) (*csmGrpHandler, error) {
	if handler == nil {
		return nil, errors.New("missing handler")
	}
	if consumerGroupName == "" {
		return nil, errors.New("missing consumer group name")
	}
	if topic == "" {
		return nil, errors.New("missing topic to consume")
	}

	meter := otel.Meter("kafka_wrapper")
	consumerProcessDuration, err := meter.Int64Histogram(
		"kafka_wrapper_consumer_process_duration",
		metric.WithDescription("consumer process duration in milliseconds"),
		metric.WithUnit("ms"),
	)
	if err != nil {
		return nil, err
	}
	e2eProcessDuration, err := meter.Int64Histogram(
		"kafka_wrapper_e2e_process_duration",
		metric.WithDescription("end-to-end processing time form publish to complete in milliseconds"),
		metric.WithUnit("ms"),
		metric.WithExplicitBucketBoundaries(
			10,
			50,
			100,
			300,
			500,
			700,
			1_000,
			5_000,
			10_000,
			30_000,
			60_000,
			120_000,
			240_000,
			300_000,
			600_000,
			1_800_000,
		),
	)
	if err != nil {
		return nil, err
	}

	return &csmGrpHandler{
		topic:             topic,
		consumerGroupName: consumerGroupName,
		handler:           handler,

		consumerProcessDuration: consumerProcessDuration,
		e2eProcessDuration:      e2eProcessDuration,
		attrs: []attribute.KeyValue{
			attribute.String("consumer_group", consumerGroupName),
			attribute.String("topic", topic),
		},
	}, nil
}

func (c *csmGrpHandler) Setup(_ sarama.ConsumerGroupSession) error {
	return nil
}

func (c *csmGrpHandler) Cleanup(_ sarama.ConsumerGroupSession) error {
	return nil
}

func (c *csmGrpHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				slog.Warn("ConsumerClaim channel has been closed")
				return nil
			}
			if msg == nil {
				slog.Warn("ConsumerClaim got nil msg, skipping")
				continue
			}

			st := time.Now()

			ctx := context.Background()
			if err := c.handler(ctx, msg); err != nil {
				return err
			}

			et := time.Now()
			c.consumerProcessDuration.Record(
				context.Background(),
				et.Sub(st).Milliseconds(),
				metric.WithAttributes(c.attrs...),
			)

			if msg.Timestamp != (time.Time{}) {
				endToEndProcessTime := et.Sub(msg.Timestamp).Milliseconds()
				c.e2eProcessDuration.Record(
					context.Background(),
					endToEndProcessTime,
					metric.WithAttributes(c.attrs...),
				)

				if endToEndProcessTime >= c.cfg.SlowMessageThreshold.Milliseconds() {
					slog.Warn(
						"[consumerHandler.ConsumeClaim] slow message",
						"message_key", convertBytesToString(msg.Key),
						"duration_ms", endToEndProcessTime,
						"consumer_group_name", c.consumerGroupName,
						"topic", c.topic,
					)
				}
			}

			session.MarkMessage(msg, "")
		case <-session.Context().Done():
			return nil
		}
	}
}

type saramaConsumerWithRetryCounter struct {
	handler      sarama.ConsumerGroupHandler
	retryCounter *counter
}

func (s saramaConsumerWithRetryCounter) Setup(session sarama.ConsumerGroupSession) error {
	return s.handler.Setup(session)
}

func (s saramaConsumerWithRetryCounter) Cleanup(session sarama.ConsumerGroupSession) error {
	return s.handler.Cleanup(session)
}

func (s saramaConsumerWithRetryCounter) ConsumeClaim(session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim) error {
	s.retryCounter.Clear()
	return s.handler.ConsumeClaim(session, claim)
}

type counter struct {
	count int
	mu    sync.RWMutex
	atomic.Int64
}

func (c *counter) Count() int {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.count
}

func (c *counter) Inc() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.count++
}

func (c *counter) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.count = 0
}
