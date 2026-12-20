package faults

import "testing"

func TestStoreFor(t *testing.T) {
	s := NewStore()
	if _, err := s.Add(Rule{OSVersion: "18.2", Model: "Phone16-Pro", Metrics: []string{"battery_drain_pct_hr", "cpu_wakeups_min"}, Multiplier: 1.25}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(Rule{Region: "eu-west", Metrics: []string{"battery_drain_pct_hr"}, Multiplier: 2}); err != nil {
		t.Fatal(err)
	}

	m := s.For("18.2.0", "4.12.1", "Phone16-Pro", "us-east")
	if m[0] != 1.25 || m[1] != 1.25 || m[2] != 1 {
		t.Fatalf("unexpected multipliers %v", m)
	}
	if m := s.For("18.2.0", "4.12.1", "Phone16-Pro", "eu-west"); m[0] != 2.5 {
		t.Fatalf("overlapping rules should multiply, got %v", m[0])
	}
	if m := s.For("18.1.0", "4.12.1", "Phone16-Pro", "us-east"); m != Identity {
		t.Fatalf("non-matching device got %v", m)
	}
	s.Clear()
	if m := s.For("18.2.0", "4.12.1", "Phone16-Pro", "eu-west"); m != Identity {
		t.Fatalf("cleared store should be identity, got %v", m)
	}
}

func TestRuleValidate(t *testing.T) {
	bad := []Rule{
		{Metrics: nil, Multiplier: 1.2},
		{Metrics: []string{"nope"}, Multiplier: 1.2},
		{Metrics: []string{"cold_launch_ms"}, Multiplier: 0},
	}
	for _, r := range bad {
		if r.Validate() == nil {
			t.Fatalf("expected invalid: %+v", r)
		}
	}
}
