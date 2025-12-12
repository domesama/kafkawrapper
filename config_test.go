package kafkawrapper

import (
	"testing"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
)

func TestToSaramaConfig_IsolationLevel(t *testing.T) {
	tests := []struct {
		name string
		give KafkaConfig
		want sarama.IsolationLevel
	}{
		{
			name: "should default ReadCommitted IsolationLevel",
			give: KafkaConfig{},
			want: sarama.ReadCommitted,
		},
		{
			name: "should set ReadCommitted IsolationLevel",
			give: KafkaConfig{IsolationLevel: IsolationLevelReadCommitted},
			want: sarama.ReadCommitted,
		},
		{
			name: "should set ReadUncommitted IsolationLevel",
			give: KafkaConfig{IsolationLevel: IsolationLevelReadUncommitted},
			want: sarama.ReadUncommitted,
		},
		{
			name: "should default ReadCommitted IsolationLevel if set invalid isolation level",
			give: KafkaConfig{IsolationLevel: IsolationLevel("invalid")},
			want: sarama.ReadCommitted,
		},
	}

	for _, tt := range tests {
		t.Run(
			tt.name, func(t *testing.T) {
				conf := tt.give.ToSaramaConfig()
				assert.Equal(t, tt.want, conf.Consumer.IsolationLevel)
			},
		)
	}
}
