package kafkawrapper

import (
	"github.com/IBM/sarama"
	"github.com/cespare/xxhash"
)

func NewConsistentHashPartition(topic string) sarama.Partitioner {
	return &ConsistentHashPartitioner{
		random: sarama.NewRandomPartitioner(topic),
	}
}

type ConsistentHashPartitioner struct {
	random sarama.Partitioner
}

func (c *ConsistentHashPartitioner) RequiresConsistency() bool {
	return true
}

func (c *ConsistentHashPartitioner) Partition(message *sarama.ProducerMessage, numPartitions int32) (int32, error) {
	key := c.getKey(message)
	if key == nil {
		return c.random.Partition(message, numPartitions)
	}
	keyBytes, err := key.Encode()
	if err != nil {
		return -1, err
	}
	hash := xxhash.Sum64(keyBytes)
	partition := jumpHash(hash, numPartitions)
	return partition, nil
}

// getKey get the key to used for partitioning
// Use the key from the partition key in the Kafka message header first, if it exists.
// Then use the key from the Kafka message key.
func (c *ConsistentHashPartitioner) getKey(message *sarama.ProducerMessage) sarama.Encoder {
	for _, h := range message.Headers {
		if string(h.Key) == RecordHeaderKeyPartitionKey {
			return sarama.ByteEncoder(h.Value)
		}
	}

	return message.Key
}

// jumpHash implements consistent hashing from this paper: http://arxiv.org/abs/1406.2294
// code is copied from https://github.com/dgryski/go-jump/blob/master/jump.go
func jumpHash(key uint64, numBuckets int32) int32 {
	var b int64 = -1
	var j int64

	for j < int64(numBuckets) {
		b = j
		key = key*2862933555777941757 + 1
		j = int64(float64(b+1) * (float64(int64(1)<<31) / float64((key>>33)+1)))
	}

	return int32(b)
}
