package rotation

import (
	"testing"
	"time"
)

// ClearPauses lifts every model's pause across all groups and reports how many
// it cleared, without touching Current or Order.
func TestClearPauses(t *testing.T) {
	now := time.Now()
	m := &Manager{state: Snapshot{Groups: []*Group{
		{ID: "sota", Order: []string{"a", "b"}, Current: "a", Paused: map[string]time.Time{"a": now.Add(time.Hour), "b": now.Add(2 * time.Hour)}},
		{ID: "sweet", Order: []string{"c", "d"}, Current: "c", Paused: map[string]time.Time{"d": now.Add(time.Hour)}},
	}}}
	cleared := m.ClearPauses()
	if cleared != 3 {
		t.Fatalf("ClearPauses = %d, want 3", cleared)
	}
	for _, g := range m.state.Groups {
		if len(g.Paused) != 0 {
			t.Fatalf("group %s still paused: %v", g.ID, g.Paused)
		}
	}
	if m.state.Groups[0].Current != "a" || m.state.Groups[1].Current != "c" {
		t.Fatal("ClearPauses must not change Current")
	}
	// A second call clears nothing.
	if again := m.ClearPauses(); again != 0 {
		t.Fatalf("second ClearPauses = %d, want 0", again)
	}
}
