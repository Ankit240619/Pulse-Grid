// Package schema embeds the telemetry .proto source so services can register
// it with the Schema Registry. `make proto` keeps this copy in sync with
// proto/pulsegrid/v1/telemetry.proto.
package schema

import _ "embed"

// TelemetryProto is the source text of pulsegrid/v1/telemetry.proto.
//
//go:embed telemetry.proto
var TelemetryProto string

// Subject is the Schema Registry subject for telemetry.raw record values.
const Subject = "telemetry.raw-value"
