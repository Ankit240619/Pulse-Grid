// Package sim generates realistic telemetry for a simulated device fleet.
package sim

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"

	"pulsegrid/internal/faults"
	pb "pulsegrid/internal/pb/pulsegrid/v1"
)

type weighted[T any] struct {
	v T
	w float64
}

func pick[T any](r *rand.Rand, xs []weighted[T]) T {
	u := r.Float64()
	for _, x := range xs {
		if u < x.w {
			return x.v
		}
		u -= x.w
	}
	return xs[len(xs)-1].v
}

// Model holds per-hardware baseline factors.
type Model struct {
	Name    string
	Battery float64 // multiplier on battery drain
	Launch  float64 // multiplier on cold launch time
}

// Cohort mix. Shares are chosen so every OS x model and app x model slice
// has well over the 500-device sample gate at 50k devices.
var (
	models = []weighted[Model]{
		{Model{"Phone16-Pro", 1.05, 0.85}, 0.20},
		{Model{"Phone16", 1.00, 0.90}, 0.20},
		{Model{"Phone15-Pro", 1.05, 0.95}, 0.15},
		{Model{"Phone15", 1.00, 1.05}, 0.20},
		{Model{"Phone14", 1.10, 1.25}, 0.15},
		{Model{"PhoneSE", 0.90, 1.30}, 0.10},
	}
	osVersions = []weighted[string]{
		{"18.1.0", 0.60}, // baseline
		{"18.2.0", 0.30}, // candidate release
		{"17.6.1", 0.10},
	}
	appVersions = []weighted[string]{
		{"4.12.1", 0.65}, // baseline
		{"4.13.0", 0.25}, // candidate release
		{"4.11.3", 0.10},
	}
	regions = []weighted[string]{
		{"us-east", 0.30},
		{"us-west", 0.20},
		{"eu-west", 0.25},
		{"ap-south", 0.25},
	}
	regionUTCOffset = map[string]int{"us-east": -5, "us-west": -8, "eu-west": 0, "ap-south": 5}
)

// Device is one simulated edge device with fixed attributes and a personal
// baseline (some devices simply drain more battery than others).
type Device struct {
	ID         string
	Model      Model
	OSVersion  string
	AppVersion string
	Region     string
	offset     [5]float64 // per-metric lognormal device offset
	Next       time.Time  // next scheduled send
}

// NewDevice creates device number i using r.
func NewDevice(i int, r *rand.Rand) *Device {
	d := &Device{
		ID:         fmt.Sprintf("dev-%06d", i),
		Model:      pick(r, models),
		OSVersion:  pick(r, osVersions),
		AppVersion: pick(r, appVersions),
		Region:     pick(r, regions),
	}
	for k := range d.offset {
		d.offset[k] = math.Exp(r.NormFloat64() * 0.25)
	}
	return d
}

// diurnal returns a daily usage cycle factor in [0.85, 1.15], peaking in the
// local afternoon. It affects baseline and candidate cohorts equally.
func diurnal(t time.Time, region string) float64 {
	h := float64(t.UTC().Hour()+regionUTCOffset[region]) + float64(t.Minute())/60
	return 1 + 0.15*math.Sin(2*math.Pi*(h-8)/24)
}

func lognormal(r *rand.Rand, sigma float64) float64 {
	return math.Exp(r.NormFloat64()*sigma - sigma*sigma/2) // mean 1
}

// poisson draws from Poisson(lambda): Knuth for small lambda, normal
// approximation for large.
func poisson(r *rand.Rand, lambda float64) uint32 {
	if lambda <= 0 {
		return 0
	}
	if lambda > 30 {
		return uint32(max(0, math.Round(lambda+math.Sqrt(lambda)*r.NormFloat64())))
	}
	l, k, p := math.Exp(-lambda), 0, 1.0
	for {
		p *= r.Float64()
		if p <= l {
			return uint32(k)
		}
		k++
	}
}

// NewUUID returns a random UUIDv4 from r (cheaper than crypto/rand at 5k/s).
func NewUUID(r *rand.Rand) string {
	var u uuid.UUID
	a, b := r.Uint64(), r.Uint64()
	for i := range 8 {
		u[i] = byte(a >> (8 * i))
		u[8+i] = byte(b >> (8 * i))
	}
	u[6] = (u[6] & 0x0f) | 0x40 // version 4
	u[8] = (u[8] & 0x3f) | 0x80 // RFC 4122 variant
	return u.String()
}

// Sample produces one event for device d at time t with fault multipliers m.
func (d *Device) Sample(r *rand.Rand, t time.Time, m faults.Multipliers) *pb.DeviceMetricEvent {
	cyc := diurnal(t, d.Region)

	battery := 4.0 * d.Model.Battery * d.offset[0] * cyc * lognormal(r, 0.30) * m[0]
	wakeups := poisson(r, 30*d.offset[1]*cyc*m[1])
	launch := 450 * d.Model.Launch * d.offset[2] * lognormal(r, 0.25) * m[2]
	hangs := poisson(r, 0.3*d.offset[3]*cyc*m[3])

	// Thermal state tracks power draw: hotter when battery drain is high.
	heat := battery / 4.0 * lognormal(r, 0.2) * m[4]
	var thermal uint32
	switch {
	case heat >= 2.5:
		thermal = 3
	case heat >= 1.8:
		thermal = 2
	case heat >= 1.3:
		thermal = 1
	}

	return &pb.DeviceMetricEvent{
		EventId:           NewUUID(r),
		DeviceId:          d.ID,
		DeviceModel:       d.Model.Name,
		OsVersion:         d.OSVersion,
		AppVersion:        d.AppVersion,
		Region:            d.Region,
		EventTimestampMs:  t.UnixMilli(),
		BatteryDrainPctHr: math.Round(min(battery, 100)*100) / 100,
		CpuWakeupsMin:     min(wakeups, 10_000),
		ColdLaunchMs:      uint32(min(launch, 120_000)),
		UiHangCount:       min(hangs, 1_000),
		ThermalState:      thermal,
	}
}

// Poison corrupts ev in one of several realistic ways (bad client builds,
// truncated writes, broken clocks). The gateway must reject every variant.
func Poison(r *rand.Rand, ev *pb.DeviceMetricEvent) {
	switch r.IntN(6) {
	case 0:
		ev.BatteryDrainPctHr = -ev.BatteryDrainPctHr - 1 // negative drain
	case 1:
		ev.ColdLaunchMs = math.MaxUint32 // uint32(-1): a "negative latency"
	case 2:
		ev.DeviceId = "" // missing required field
	case 3:
		ev.EventId = "not-a-uuid"
	case 4:
		ev.EventTimestampMs = time.Now().Add(2 * time.Hour).UnixMilli() // clock skew
	case 5:
		ev.ThermalState = 9
	}
}
