// Package faults defines fault-injection rules shared by the fleet simulator
// and the pulsectl CLI, plus a thread-safe in-memory rule store.
package faults

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// Metrics that a fault can degrade.
var Metrics = []string{
	"battery_drain_pct_hr",
	"cpu_wakeups_min",
	"cold_launch_ms",
	"ui_hang_count",
	"thermal_state",
}

// Rule multiplies the chosen metrics for devices matching every non-empty
// selector. Version selectors match by prefix ("18.2" matches "18.2.0").
type Rule struct {
	ID         int       `json:"id"`
	OSVersion  string    `json:"os_version,omitempty"`
	AppVersion string    `json:"app_version,omitempty"`
	Model      string    `json:"device_model,omitempty"`
	Region     string    `json:"region,omitempty"`
	Metrics    []string  `json:"metrics"`
	Multiplier float64   `json:"multiplier"`
	CreatedAt  time.Time `json:"created_at"`
}

// Validate checks that the rule is well-formed.
func (r Rule) Validate() error {
	if len(r.Metrics) == 0 {
		return errors.New("at least one metric is required")
	}
	for _, m := range r.Metrics {
		if !slices.Contains(Metrics, m) {
			return fmt.Errorf("unknown metric %q (valid: %s)", m, strings.Join(Metrics, ", "))
		}
	}
	if r.Multiplier <= 0 || r.Multiplier > 100 {
		return errors.New("multiplier must be in (0, 100]")
	}
	return nil
}

// Matches reports whether a device with the given attributes is selected.
func (r Rule) Matches(osVersion, appVersion, model, region string) bool {
	return strings.HasPrefix(osVersion, r.OSVersion) &&
		strings.HasPrefix(appVersion, r.AppVersion) &&
		(r.Model == "" || r.Model == model) &&
		(r.Region == "" || r.Region == region)
}

// Multipliers is the combined per-metric multiplier for one device, indexed
// like Metrics. The zero value is invalid; use Identity.
type Multipliers [5]float64

// Identity applies no fault.
var Identity = Multipliers{1, 1, 1, 1, 1}

// Store holds the active rules.
type Store struct {
	mu      sync.RWMutex
	nextID  int
	rules   []Rule
	version int // bumps on every change so callers can cache per-device results
}

// NewStore returns an empty store.
func NewStore() *Store { return &Store{nextID: 1} }

// Add validates and stores r, returning it with ID and timestamp set.
func (s *Store) Add(r Rule) (Rule, error) {
	if err := r.Validate(); err != nil {
		return Rule{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r.ID = s.nextID
	r.CreatedAt = time.Now().UTC()
	s.nextID++
	s.rules = append(s.rules, r)
	s.version++
	return r, nil
}

// Remove deletes the rule with the given ID.
func (s *Store) Remove(id int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, r := range s.rules {
		if r.ID == id {
			s.rules = slices.Delete(s.rules, i, i+1)
			s.version++
			return true
		}
	}
	return false
}

// Clear removes all rules.
func (s *Store) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rules = nil
	s.version++
}

// List returns a copy of the active rules.
func (s *Store) List() []Rule {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.rules)
}

// Version returns a counter that changes whenever the rule set changes.
func (s *Store) Version() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.version
}

// For returns the combined multipliers for a device. Overlapping rules multiply.
func (s *Store) For(osVersion, appVersion, model, region string) Multipliers {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := Identity
	for _, r := range s.rules {
		if !r.Matches(osVersion, appVersion, model, region) {
			continue
		}
		for _, name := range r.Metrics {
			m[slices.Index(Metrics, name)] *= r.Multiplier
		}
	}
	return m
}
