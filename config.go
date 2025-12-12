package kafkawrapper

import (
	"crypto/tls"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/IBM/sarama"
	gometrics "github.com/rcrowley/go-metrics"
)

var hostname string
var once sync.Once

func init() {
	hostname, _ = os.Hostname()
}

func disableMetric() {
	// disable go-metrics just once to prevent race condition
	once.Do(
		func() {
			gometrics.UseNilMetrics = true
		},
	)
}

type IsolationLevel string

const (
	IsolationLevelReadCommitted   IsolationLevel = "READ_COMMITTED"
	IsolationLevelReadUncommitted IsolationLevel = "READ_UNCOMMITTED"
)

type KafkaConfig struct {
	// A user-provided string sent with every request to the brokers for logging,
	// debugging, and auditing purposes. Defaults to current host name, but you should
	// probably set it to something specific to your application.
	ClientID                 string         `env:"KAFKA_CLIENT_ID" envconfig:"KAFKA_CLIENT_ID"`
	BootstrapServers         []string       `env:"KAFKA_BOOTSTRAP_SERVERS" envconfig:"KAFKA_BOOTSTRAP_SERVERS"`
	SaslEnabled              bool           `env:"KAFKA_SASL_ENABLED" envconfig:"KAFKA_SASL_ENABLED" default:"true"`
	SaslMechanisms           string         `env:"KAFKA_SASL_MECHANISMS" envconfig:"KAFKA_SASL_MECHANISMS" default:"PLAIN"`
	SaslUsername             string         `env:"KAFKA_SASL_USERNAME" envconfig:"KAFKA_SASL_USERNAME"`
	SaslPassword             string         `env:"KAFKA_SASL_PASSWORD" envconfig:"KAFKA_SASL_PASSWORD"`
	TlsEnabled               bool           `env:"KAFKA_TLS_ENABLED" envconfig:"KAFKA_TLS_ENABLED" default:"true"` // nolint ST1003
	IsolationLevel           IsolationLevel `env:"KAFKA_ISOLATION_LEVEL" envconfig:"KAFKA_ISOLATION_LEVEL" default:"READ_COMMITTED"`
	AutoOffsetReset          string         `env:"KAFKA_AUTO_OFFSET_RESET" envconfig:"KAFKA_AUTO_OFFSET_RESET"`
	EnableAutoCommit         bool           `env:"KAFKA_ENABLE_AUTO_COMMIT" envconfig:"KAFKA_ENABLE_AUTO_COMMIT"`
	ProducerRetryMax         int            `env:"KAFKA_PRODUCER_RETRY_MAX" envconfig:"KAFKA_PRODUCER_RETRY_MAX" default:"3"`
	ProducerRetryBackoff     time.Duration  `env:"KAFKA_PRODUCER_RETRY_BACKOFF" envconfig:"KAFKA_PRODUCER_RETRY_BACKOFF" default:"100ms"`
	ProducerFlushMessages    int            `env:"KAFKA_PRODUCER_FLUSH_MESSAGES" envconfig:"KAFKA_PRODUCER_FLUSH_MESSAGES" default:"0"`
	ProducerFlushMaxMessages int            `env:"KAFKA_PRODUCER_FLUSH_MAX_MESSAGES" envconfig:"KAFKA_PRODUCER_FLUSH_MAX_MESSAGES" default:"0"`
	ProducerFlushBytes       int            `env:"KAFKA_PRODUCER_FLUSH_BYTES" envconfig:"KAFKA_PRODUCER_FLUSH_BYTES" default:"1048576"`
	ProducerFlushFrequency   time.Duration  `env:"KAFKA_PRODUCER_FLUSH_FREQUENCY" envconfig:"KAFKA_PRODUCER_FLUSH_FREQUENCY" default:"100ms"`
	ProducerRequiredAcks     int16          `env:"KAFKA_PRODUCER_REQUIRED_ACKS" envconfig:"KAFKA_PRODUCER_REQUIRED_ACKS" default:"-1"`
	ProducerTimeout          time.Duration  `env:"KAFKA_PRODUCER_TIMEOUT" envconfig:"KAFKA_PRODUCER_TIMEOUT" default:"10s"`
	ProducerIdempotent       bool           `env:"KAFKA_PRODUCER_IDEMPOTENT" envconfig:"KAFKA_PRODUCER_IDEMPOTENT" default:"true"`
	CompressionType          string         `env:"KAFKA_COMPRESSION_TYPE" envconfig:"KAFKA_COMPRESSION_TYPE" default:"lz4"`
	Debug                    bool           `env:"SARAMA_DEBUG" envconfig:"SARAMA_DEBUG" default:"false"`
	InsecureSkipVerify       bool           `env:"KAFKA_INSECURE_SKIP_VERIFY" envconfig:"KAFKA_INSECURE_SKIP_VERIFY" default:"false"`
	ConsumerGroupMaxRetry    int            `env:"KAFKA_CONSUMER_GROUP_MAX_RETRY" envconfig:"KAFKA_CONSUMER_GROUP_MAX_RETRY" default:"10"`
	MetricsDisabled          bool           `env:"KAFKA_METRICS_DISABLED" envconfig:"KAFKA_METRICS_DISABLED" default:"false"`
	KeepAlive                time.Duration  `env:"KAFKA_KEEPALIVE" envconfig:"KAFKA_KEEPALIVE"`
	SlowMessageThreshold     time.Duration  `env:"KAFKA_SLOW_MESSAGE_THRESHOLD" envconfig:"KAFKA_SLOW_MESSAGE_THRESHOLD" default:"5s"`

	producerPartitioner sarama.PartitionerConstructor
	tlsConfig           *tls.Config
}

type KafkaConfigOption interface {
	apply(cfg *KafkaConfig)
}

type kafkaConfigOptionFunc func(*KafkaConfig)

func (fn kafkaConfigOptionFunc) apply(cfg *KafkaConfig) {
	fn(cfg)
}

func WithDefaultPartitioner() KafkaConfigOption {
	return kafkaConfigOptionFunc(
		func(cfg *KafkaConfig) {
			cfg.producerPartitioner = sarama.NewHashPartitioner
		},
	)
}

func WithPartitioner(partitioner sarama.PartitionerConstructor) KafkaConfigOption {
	return kafkaConfigOptionFunc(
		func(cfg *KafkaConfig) {
			cfg.producerPartitioner = partitioner
		},
	)
}

func WithTLSConfig(tlsConfig *tls.Config) KafkaConfigOption {
	return kafkaConfigOptionFunc(
		func(cfg *KafkaConfig) {
			cfg.tlsConfig = tlsConfig
		},
	)
}

func WithProducerIdempotent(enable bool) KafkaConfigOption {
	return kafkaConfigOptionFunc(
		func(cfg *KafkaConfig) {
			cfg.ProducerIdempotent = enable
		},
	)
}

func (k KafkaConfig) ToSaramaConfig(opts ...KafkaConfigOption) *sarama.Config {
	for _, opt := range opts {
		opt.apply(&k)
	}

	c := sarama.NewConfig()

	c.ClientID = k.ClientID
	if k.ClientID == "" {
		c.ClientID = hostname
	}

	c.Net.KeepAlive = k.KeepAlive

	c.Net.TLS.Enable = k.TlsEnabled
	if k.TlsEnabled {
		if k.tlsConfig == nil {
			// #nosec G402
			c.Net.TLS.Config = &tls.Config{InsecureSkipVerify: k.InsecureSkipVerify}
		} else {
			c.Net.TLS.Config = k.tlsConfig
		}
	}
	c.Producer.Retry.Max = k.ProducerRetryMax
	c.Producer.Retry.Backoff = k.ProducerRetryBackoff
	c.Producer.Flush.Messages = k.ProducerFlushMessages
	c.Producer.Flush.Bytes = k.ProducerFlushBytes
	c.Producer.Flush.Frequency = k.ProducerFlushFrequency
	c.Producer.Flush.MaxMessages = k.ProducerFlushMaxMessages

	c.Producer.RequiredAcks = sarama.RequiredAcks(k.ProducerRequiredAcks)
	c.Producer.Compression = k.producerCompressionCodec()
	c.Producer.Timeout = k.ProducerTimeout
	if k.ProducerIdempotent {
		c.Producer.Idempotent = true
		c.Net.MaxOpenRequests = 1 // idempotent required MaxOpenRequests=1 and it's an implicit config - cannot set by user
	}

	// Enable producer to return successes/errors on the channel for instrumentation
	c.Producer.Return.Errors = true
	c.Producer.Return.Successes = true

	if k.producerPartitioner != nil {
		c.Producer.Partitioner = k.producerPartitioner
	} else {
		c.Producer.Partitioner = NewConsistentHashPartition
	}

	// Enable consumer to return errors on the channel for instrumentation
	c.Consumer.Return.Errors = true

	c.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRange()}

	c.Consumer.IsolationLevel = parseIsolationLevel(k.IsolationLevel)

	return c
}

func (k KafkaConfig) producerCompressionCodec() sarama.CompressionCodec {
	if k.CompressionType == "" {
		return sarama.CompressionNone
	}

	codec := sarama.CompressionNone
	if err := codec.UnmarshalText([]byte(k.CompressionType)); err != nil {
		panic(fmt.Errorf("invalid kafka producer codec. input=%s err=%s", k.CompressionType, err))
	}
	return codec
}

func parseIsolationLevel(level IsolationLevel) sarama.IsolationLevel {
	switch level {
	case IsolationLevelReadCommitted:
		return sarama.ReadCommitted
	case IsolationLevelReadUncommitted:
		return sarama.ReadUncommitted
	default:
		return sarama.ReadCommitted
	}
}
