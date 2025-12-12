package kafkawrapper_test

import (
	"errors"
	"testing"

	"github.com/domesama/kafkawrapper"

	"github.com/IBM/sarama"
)

func TestErrHandlerFn(t *testing.T) {
	t.Run(
		"normal", func(t *testing.T) {
			kafkawrapper.ErrHandlerFn(
				&sarama.ProducerError{
					Msg: &sarama.ProducerMessage{
						Topic: "test",
						Key:   sarama.StringEncoder("msg-key-00001"),
					},
					Err: errors.New("kafka producer error sth"),
				},
			)
		},
	)

	t.Run(
		"no key", func(t *testing.T) {
			kafkawrapper.ErrHandlerFn(
				&sarama.ProducerError{
					Msg: &sarama.ProducerMessage{
						Topic: "test",
						Key:   nil,
					},
					Err: errors.New("kafka producer error sth"),
				},
			)
		},
	)

	t.Run(
		"no key str encoder", func(t *testing.T) {
			var se sarama.StringEncoder
			kafkawrapper.ErrHandlerFn(
				&sarama.ProducerError{
					Msg: &sarama.ProducerMessage{
						Topic: "test",
						Key:   se,
					},
					Err: errors.New("kafka producer error sth"),
				},
			)
		},
	)

	t.Run(
		"no key byte encoder", func(t *testing.T) {
			var se sarama.ByteEncoder
			kafkawrapper.ErrHandlerFn(
				&sarama.ProducerError{
					Msg: &sarama.ProducerMessage{
						Topic: "test",
						Key:   se,
					},
					Err: errors.New("kafka producer error sth"),
				},
			)
		},
	)

	t.Run(
		"key byte", func(t *testing.T) {
			kafkawrapper.ErrHandlerFn(
				&sarama.ProducerError{
					Msg: &sarama.ProducerMessage{
						Topic: "test",
						Key:   sarama.ByteEncoder("msg-key-00001"),
					},
					Err: errors.New("kafka producer error sth"),
				},
			)
		},
	)
}
