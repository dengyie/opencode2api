package models

import (
	"testing"
	"time"
)

// untilNextUTCMidnight lands exactly on the next 00:00 UTC with a one-minute
// floor.
func TestUntilNextUTCMidnight(t *testing.T) {
	cases := []time.Time{
		time.Date(2026, 12, 4, 18, 13, 0, 0, time.UTC),
		time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC), // exactly midnight
		time.Date(2026, 12, 4, 23, 59, 30, 0, time.UTC),
	}
	for _, now := range cases {
		d := untilNextUTCMidnight(now)
		if d < time.Minute {
			t.Fatalf("%v: interval %v below the one-minute floor", now, d)
		}
		next := now.UTC().Add(d)
		if next.Hour() != 0 || next.Minute() != 0 {
			t.Fatalf("%v: next = %v, want a 00:00 UTC instant", now, next)
		}
	}
}

// A probe failure naming the daily free-usage wall ("http_429") schedules the
// recheck for the next 00:00 UTC instead of the hourly cadence; other failures
// keep the existing intervals.
func TestRecord429SchedulesUTCMidnight(t *testing.T) {
	reg, err := AvailabilityStore("")
	if err != nil {
		t.Fatal(err)
	}
	// Seed a due record via a first successful probe so the generation matches.
	reg.items["m"] = Availability{Model: "m"}
	gen := reg.items["m"].Generation

	now := time.Date(2026, 12, 4, 18, 0, 0, 0, time.UTC)
	if err := reg.Record("m", gen, false, "http_429", "anonymous", now, EffortProbe{}); err != nil {
		t.Fatal(err)
	}
	got := reg.items["m"].NextCheck
	want := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("NextCheck = %v, want the next UTC midnight %v", got, want)
	}
	if reg.items["m"].Disabled {
		t.Fatal("a 429 must not disable the model")
	}

	// A generic failure keeps the hourly cadence.
	reg.items["n"] = Availability{Model: "n"}
	genN := reg.items["n"].Generation
	if err := reg.Record("n", genN, false, "timeout", "anonymous", now, EffortProbe{}); err != nil {
		t.Fatal(err)
	}
	if d := reg.items["n"].NextCheck.Sub(now); d != FreeModelCheckInterval {
		t.Fatalf("generic failure interval = %v, want %v", d, FreeModelCheckInterval)
	}
}

// ResetAll re-enables automatic models, makes them due now, bumps generation,
// and leaves a manually pinned model untouched.
func TestResetAll(t *testing.T) {
	reg, err := AvailabilityStore("")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 5, 0, 0, 5, 0, time.UTC)
	reg.items["auto"] = Availability{Model: "auto", Disabled: true, Reason: "model_unavailable", NextCheck: now.Add(20 * time.Hour), Generation: 3}
	reg.items["manual"] = Availability{Model: "manual", Manual: true, Disabled: true, Reason: "model_unavailable", NextCheck: now.Add(20 * time.Hour), Generation: 1}

	changed, err := reg.ResetAll(now)
	if err != nil {
		t.Fatal(err)
	}
	if changed != 1 {
		t.Fatalf("ResetAll changed = %d, want 1 (manual is skipped)", changed)
	}
	auto := reg.items["auto"]
	if auto.Disabled || auto.Reason != "" || !auto.NextCheck.Equal(now) {
		t.Fatalf("auto = %+v, want re-enabled and due now", auto)
	}
	if auto.Generation != 4 {
		t.Fatalf("auto generation = %d, want bumped to 4", auto.Generation)
	}
	if man := reg.items["manual"]; !man.Manual || !man.Disabled || man.Generation != 1 {
		t.Fatalf("manual = %+v, want untouched", man)
	}
}
