// Package kafkax holds PulseGrid's Kafka topic names, client options and the
// Confluent wire-format helpers for telemetry records.
package kafkax

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
	"google.golang.org/protobuf/proto"

	pb "pulsegrid/internal/pb/pulsegrid/v1"
	"pulsegrid/internal/schema"
)

// Topic names.
const (
	TopicRaw         = "telemetry.raw"
	TopicDLQ         = "telemetry.dlq"
	TopicLate        = "telemetry.late"
	TopicRegressions = "regressions.detected"
)

// ProducerOpts are the durable, compressed producer settings used for
// telemetry: idempotent producer, acks=all, LZ4, short linger.
func ProducerOpts(brokers []string) []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.ProduceRequestTimeout(10 * time.Second),
	}
}

// RegisterTelemetrySchema registers telemetry.proto under the telemetry.raw
// value subject and returns its schema ID. Registration is idempotent; the
// registry rejects the schema if it breaks the configured compatibility level.
// It retries until ctx is done, since the registry may still be starting.
func RegisterTelemetrySchema(ctx context.Context, registryURL string) (int, error) {
	cl, err := sr.NewClient(sr.URLs(registryURL))
	if err != nil {
		return 0, err
	}
	for {
		ss, err := cl.CreateSchema(ctx, schema.Subject, sr.Schema{
			Schema: schema.TelemetryProto,
			Type:   sr.TypeProtobuf,
		})
		if err == nil {
			return ss.ID, nil
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("register schema: %w (last error: %v)", ctx.Err(), err)
		case <-time.After(2 * time.Second):
		}
	}
}

// DeviceMetricEvent is the first message in telemetry.proto, so its Confluent
// message-index path is [0].
var eventIndex = []int{0}

// AppendEncodeEvent appends the Confluent wire-format encoding of ev to b:
// magic byte 0, big-endian schema ID, message index, protobuf payload.
func AppendEncodeEvent(b []byte, schemaID int, ev *pb.DeviceMetricEvent) ([]byte, error) {
	b, _ = (&sr.ConfluentHeader{}).AppendEncode(b, schemaID, eventIndex)
	return proto.MarshalOptions{}.MarshalAppend(b, ev)
}

// ErrBadHeader is returned when a record is not in Confluent wire format.
var ErrBadHeader = errors.New("kafkax: not confluent wire format")

// DecodeEvent parses a Confluent wire-format telemetry record into ev and
// returns the schema ID it was written with.
func DecodeEvent(b []byte, ev *pb.DeviceMetricEvent) (int, error) {
	if len(b) < 6 || b[0] != 0 {
		return 0, ErrBadHeader
	}
	id := int(binary.BigEndian.Uint32(b[1:5]))
	rest := b[5:]

	// Message indexes: zigzag varint count, then that many zigzag varints.
	// A count of 0 is the shorthand for index path [0].
	n, k := binary.Varint(rest)
	if k <= 0 || n < 0 {
		return 0, ErrBadHeader
	}
	rest = rest[k:]
	for i := int64(0); i < n; i++ {
		if _, k = binary.Varint(rest); k <= 0 {
			return 0, ErrBadHeader
		}
		rest = rest[k:]
	}
	return id, proto.Unmarshal(rest, ev)
}
