package kafkawrapper

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/IBM/sarama"
)

type AsyncProducer interface {
	PublishRawAtMostOnce(ctx context.Context, topic string, messageKey string, payload []byte,
		headers map[string]string)
	PublishAtMostOnce(ctx context.Context, msg Message, opts ...Option)
	Close() error
	Unwrap() sarama.Client
}

type asyncProducer struct {
	producer sarama.AsyncProducer
	client   sarama.Client
}

// PublishRawAtMostOnce published a message with at most once guarantee.
// messageKey is a key of message sent to kafka. it also used to determine Kafka partition number. if an empty string is provided, partition will be random.
// If you want to publish a different message key into the same partition
//
// If the context.Context provided in `ctx` contains a Span then
// a new Span will be a child of that span, otherwise it will be a root span.
func (p *asyncProducer) PublishRawAtMostOnce(ctx context.Context, topic string, messageKey string, payload []byte,
	headers map[string]string) {
	p.PublishAtMostOnce(
		ctx, &rawMessage{
			topic:   topic,
			key:     messageKey,
			payload: payload,
			header:  headers,
		},
	)
}

// PublishAtMostOnce published a message with at most once guarantee.
//
// If the context.Context provided in `ctx` contains a Span then
// a new Span will be a child of that span, otherwise it will be a root span.
func (p *asyncProducer) PublishAtMostOnce(ctx context.Context, msg Message, opts ...Option) {
	produceMsg, err := toProducerMessage(ctx, msg, opts...)
	if err != nil {
		return
	}
	p.producer.Input() <- produceMsg
}

func (p *asyncProducer) Close() error {
	return p.producer.Close()
}

func (p *asyncProducer) Unwrap() sarama.Client {
	return p.client
}

var ErrHandlerFn = func(pe *sarama.ProducerError) {
	if keyStr, ok := pe.Msg.Key.(sarama.StringEncoder); ok {
		slog.Error(fmt.Sprintf("produce message error msg_topic %s msg_key %s", pe.Msg.Topic, keyStr))
	} else {
		slog.Error(fmt.Sprintf("produce message errormsg_key %s", keyStr))
	}
}

// SuccessHandleFn it could override this function for handling the success produces messages in asynchronize producer
var SuccessHandleFn = func(pe *sarama.ProducerMessage) {}
