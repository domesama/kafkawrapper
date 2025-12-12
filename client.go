package kafkawrapper

import (
	"github.com/IBM/sarama"
)

type KafkaClient struct {
	cfg       KafkaConfig
	saramaCfg *sarama.Config
}

// NewAsyncProducer this function initials the Asynchronize Producer
func NewAsyncProducer(config KafkaConfig, opts ...KafkaConfigOption) (AsyncProducer, error) {
	kafkaConfig := newKafkaConfig(config, opts...)

	if kafkaConfig.cfg.MetricsDisabled {
		// disable go-metrics
		disableMetric()
	}

	kafkaClient, err := sarama.NewClient(kafkaConfig.cfg.BootstrapServers, kafkaConfig.saramaCfg)
	if err != nil {
		return nil, err
	}

	producer, err := sarama.NewAsyncProducerFromClient(kafkaClient)
	if err != nil {
		return nil, err
	}

	go receiveUntilClose(producer.Successes(), SuccessHandleFn)
	go receiveUntilClose(producer.Errors(), ErrHandlerFn)

	return &asyncProducer{
		producer: producer,
		client:   kafkaClient,
	}, nil
}

// NewConsumerGroup this function initials the Consumer Group
func NewConsumerGroup(
	cfg KafkaConfig,
	consumerGroup string,
	topic string,
	ignoreOldMessage bool,
	handler MessageHandler[*sarama.ConsumerMessage],
) (ConsumerGroup, error) {
	h, err := createSaramaConsumerGroupHandler(topic, consumerGroup, handler)
	if err != nil {
		return nil, err
	}

	return createConsumerGroup(cfg, topic, consumerGroup, h, ignoreOldMessage)
}

func newKafkaConfig(cfg KafkaConfig, opts ...KafkaConfigOption) *KafkaClient {
	return &KafkaClient{
		cfg:       cfg,
		saramaCfg: cfg.ToSaramaConfig(opts...),
	}
}
