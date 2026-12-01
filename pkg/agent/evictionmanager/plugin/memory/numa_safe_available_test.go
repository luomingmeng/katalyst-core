package memory

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNumaZoneSampleSafeAvailable(t *testing.T) {
	t.Parallel()
	sample := numaZoneSample{Free: 100, FileInactive: 50, SlabReclaimable: 10}
	require.Equal(t, uint64(160), sample.safeAvailable())
}

func TestEvaluateNumaSafeAvailableGate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		entries     []numaGateEntry
		scaleFactor float64
		wantOpen    bool
		wantBelow   bool
	}{
		{
			name:        "no entries never opens",
			entries:     nil,
			scaleFactor: 1.5,
			wantOpen:    false,
			wantBelow:   false,
		},
		{
			name: "single node below its bound with no aggregate headroom",
			entries: []numaGateEntry{
				{NumaID: 0, Safe: 100, LowBound: 200},
				{NumaID: 1, Safe: 400, LowBound: 200},
			},
			scaleFactor: 1.5,
			wantOpen:    true,
			wantBelow:   true,
		},
		{
			name: "imbalanced node is suppressed while the aggregate has headroom",
			entries: []numaGateEntry{
				{NumaID: 0, Safe: 100, LowBound: 200},
				{NumaID: 1, Safe: 900, LowBound: 200},
			},
			scaleFactor: 1.5,
			wantOpen:    false,
			wantBelow:   true,
		},
		{
			name: "aggregate below the scaled bound keeps the gate open",
			entries: []numaGateEntry{
				{NumaID: 0, Safe: 100, LowBound: 200},
				{NumaID: 1, Safe: 200, LowBound: 200},
			},
			scaleFactor: 1.5,
			wantOpen:    true,
			wantBelow:   true,
		},
		{
			name: "no node below its bound never opens even when the aggregate is low",
			entries: []numaGateEntry{
				{NumaID: 0, Safe: 210, LowBound: 200},
				{NumaID: 1, Safe: 210, LowBound: 200},
			},
			scaleFactor: 2,
			wantOpen:    false,
			wantBelow:   false,
		},
		{
			name: "zero bound degrades to closed",
			entries: []numaGateEntry{
				{NumaID: 0, Safe: 0, LowBound: 0},
			},
			scaleFactor: 1.5,
			wantOpen:    false,
			wantBelow:   false,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			decision := evaluateNumaSafeAvailableGate(tt.entries, tt.scaleFactor)
			require.Equal(t, tt.wantOpen, decision.Open)
			require.Equal(t, tt.wantBelow, decision.NodeBelow)
		})
	}
}
