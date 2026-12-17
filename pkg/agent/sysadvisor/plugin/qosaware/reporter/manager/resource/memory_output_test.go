/*
Copyright 2026 The Katalyst Authors.
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software distributed
under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and limitations under the License.
*/
package resource

import (
	"context"
	"sync"
	"testing"
	"time"

	"errors"
	"github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/metacache"
	hmadvisor "github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/plugin/qosaware/resource"
	"github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/types"
	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	"github.com/kubewharf/katalyst-core/pkg/metrics"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

type memoryTestAdvisor struct {
	*hmadvisor.SubResourceAdvisorStub
	value    int64
	snapshot *types.MemoryHeadroomSnapshot
}

func (a *memoryTestAdvisor) GetMemoryHeadroomSnapshot() *types.MemoryHeadroomSnapshot {
	if a.snapshot != nil {
		return a.snapshot.Clone()
	}
	q := *resource.NewQuantity(a.value, resource.BinarySI)
	return &types.MemoryHeadroomSnapshot{SampleStartedAt: time.Now(), CurrentHeadroom: map[int]resource.Quantity{0: q}, Valid: true, EnableReclaim: true}
}

func (a *memoryTestAdvisor) GetHeadroom() (resource.Quantity, map[int]resource.Quantity, error) {
	q := *resource.NewQuantity(a.value, resource.BinarySI)
	return q, map[int]resource.Quantity{0: q}, nil
}

type memoryTestWrapper struct{ advisor *memoryTestAdvisor }

func (a *memoryTestWrapper) Run(context.Context) {}
func (a *memoryTestWrapper) GetSubAdvisor(types.QoSResourceName) (hmadvisor.SubResourceAdvisor, error) {
	return a.advisor, nil
}

// A short window reproduces the same old-value hold without a wall-clock wait.
func TestMemoryOutputDoesNotHoldCurrentDecrease(t *testing.T) {
	advisor := &memoryTestAdvisor{SubResourceAdvisorStub: hmadvisor.NewSubResourceAdvisorStub(), value: 100}
	m := NewGenericHeadroomManager(v1.ResourceMemory, false, false, time.Second, &memoryTestWrapper{advisor}, metrics.DummyMetrics{},
		GenericSlidingWindowOptions{SlidingWindowTime: time.Second, MinStep: resource.MustParse("10"), MaxStep: resource.MustParse("10")},
		func() GenericReclaimOptions { return GenericReclaimOptions{EnableReclaim: true} }, generateTestMetaServer(t), newTestMetaCache(t))
	// Use the actual memory manager, including its production sync dispatch.
	memory := &memoryHeadroomManagerImpl{GenericHeadroomManager: m}
	m.finalizeResult = memory.finalize
	memory.sync(context.Background())
	memory.sync(context.Background())
	advisor.value = 4
	memory.sync(context.Background())
	got, err := memory.GetNumaAllocatable()
	require.NoError(t, err)
	q := got[0]
	require.LessOrEqual(t, q.Value(), int64(4), "memory output must not preserve the old downward step limit")
}

func memoryOutputFixture(t *testing.T) (*memoryHeadroomManagerImpl, *memoryTestAdvisor) {
	t.Helper()
	a := &memoryTestAdvisor{SubResourceAdvisorStub: hmadvisor.NewSubResourceAdvisorStub(), value: 100}
	gm := NewGenericHeadroomManager(v1.ResourceMemory, false, false, time.Second, &memoryTestWrapper{a}, metrics.DummyMetrics{},
		GenericSlidingWindowOptions{SlidingWindowTime: time.Second, MinStep: resource.MustParse("10"), MaxStep: resource.MustParse("10")},
		func() GenericReclaimOptions { return GenericReclaimOptions{EnableReclaim: true} }, generateTestMetaServer(t), newTestMetaCache(t))
	m := &memoryHeadroomManagerImpl{GenericHeadroomManager: gm}
	gm.finalizeResult = m.finalize
	m.sync(context.Background())
	m.sync(context.Background())
	return m, a
}
func outputSnapshot(gen uint64, current, cap int64) *types.MemoryHeadroomSnapshot {
	return &types.MemoryHeadroomSnapshot{Generation: gen, SampleStartedAt: time.Now(), CurrentHeadroom: map[int]resource.Quantity{0: *resource.NewQuantity(current, resource.BinarySI)}, SafeCapacity: map[int]resource.Quantity{0: *resource.NewQuantity(cap, resource.BinarySI)}, Valid: true, EnableReclaim: true}
}
func TestMemoryOutputCurrentAdviceAndRecovery(t *testing.T) {
	m, a := memoryOutputFixture(t)
	s := outputSnapshot(1, 100, 4)
	values, err := m.ConstrainMemoryHeadroom(s)
	require.NoError(t, err)
	q := values[0]
	require.EqualValues(t, 4, q.Value())
	cached, ok := m.metaCache.GetHeadroomEntries(string(v1.ResourceMemory))
	require.True(t, ok)
	require.EqualValues(t, 4, cached.TotalHeadroom)
	// Recovery cannot rise from the window's old 100 baseline, nor from RPC frequency.
	s = outputSnapshot(2, 100, 100)
	for i := 0; i < 5; i++ {
		values, err = m.ConstrainMemoryHeadroom(s)
		require.NoError(t, err)
		q = values[0]
		require.EqualValues(t, 4, q.Value())
	}
	a.snapshot = s
	m.sync(context.Background())
	values, err = m.GetNumaAllocatable()
	require.NoError(t, err)
	q = values[0]
	require.EqualValues(t, 14, q.Value())
	_, err = m.ConstrainMemoryHeadroom(outputSnapshot(1, 100, 100))
	require.Error(t, err)
	values, err = m.GetNumaAllocatable()
	require.NoError(t, err)
	q = values[0]
	require.EqualValues(t, 14, q.Value())
}
func TestMemoryOutputZeroFailureAndMinimum(t *testing.T) {
	for _, reason := range []string{"zero target", "invalid", "expired", "disabled"} {
		t.Run(reason, func(t *testing.T) {
			m, a := memoryOutputFixture(t)
			s := outputSnapshot(1, 100, 0)
			s.MinForReport = resource.MustParse("500")
			switch reason {
			case "invalid":
				s.SafeCapacity[0] = resource.MustParse("100")
				s.Valid = false
			case "expired":
				s.SampleStartedAt = time.Now().Add(-3 * time.Second)
			case "disabled":
				s.EnableReclaim = false
			}
			values, err := m.ConstrainMemoryHeadroom(s)
			require.NoError(t, err)
			q := values[0]
			require.Zero(t, q.Value())
			a.snapshot = s
			m.sync(context.Background())
			values, err = m.GetNumaAllocatable()
			require.NoError(t, err)
			q = values[0]
			require.Zero(t, q.Value())
			total, err := m.GetAllocatable()
			require.NoError(t, err)
			require.Zero(t, total.Value())
		})
	}
}
func TestMemoryOutputInitialWarmupAndShape(t *testing.T) {
	m, _ := memoryOutputFixture(t)
	m.lastReportResult = nil
	m.lastNUMAReportResult = map[int]resource.Quantity{}
	s := outputSnapshot(1, 100, 100)
	values, err := m.ConstrainMemoryHeadroom(s)
	require.NoError(t, err)
	q := values[0]
	require.Zero(t, q.Value(), "RPC alone cannot create a warm window")
}

func TestMemoryOutputConcurrentAdviceAndPeriodicSnapshot(t *testing.T) {
	m, a := memoryOutputFixture(t)
	s := outputSnapshot(1, 100, 4)
	a.snapshot = s
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 10; j++ {
				_, _ = m.ConstrainMemoryHeadroom(s)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 10; i++ {
			m.sync(context.Background())
		}
	}()
	close(start)
	wg.Wait()
	values, err := m.GetNumaAllocatable()
	require.NoError(t, err)
	q := values[0]
	require.EqualValues(t, 4, q.Value())
	cached, ok := m.metaCache.GetHeadroomEntries(string(v1.ResourceMemory))
	require.True(t, ok)
	require.EqualValues(t, 4, cached.TotalHeadroom)
}

func TestMemoryOutputCurrentReserveBoundsBothPaths(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		current, reserved, minimum, want int64
	}{
		{"reserve tightened", 100, 20, 0, 80},
		{"current decreased", 60, 20, 0, 40},
		{"minimum retained", 60, 50, 30, 30},
		{"minimum cannot exceed current", 60, 50, 90, 60},
		{"reserve exhausts supply", 60, 80, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, a := memoryOutputFixture(t)
			s := outputSnapshot(1, tc.current, 100)
			s.ReservedForReport = *resource.NewQuantity(tc.reserved, resource.BinarySI)
			s.MinForReport = *resource.NewQuantity(tc.minimum, resource.BinarySI)
			values, err := m.ConstrainMemoryHeadroom(s)
			require.NoError(t, err)
			q := values[0]
			require.EqualValues(t, tc.want, q.Value())
			a.snapshot = s
			m.sync(context.Background())
			values, err = m.GetNumaAllocatable()
			require.NoError(t, err)
			q = values[0]
			require.EqualValues(t, tc.want, q.Value())
			// Exercise the periodic entry independently; a preceding RPC must not
			// hide a stale-window error by already lowering the published baseline.
			periodic, source := memoryOutputFixture(t)
			source.snapshot = s
			periodic.sync(context.Background())
			periodicValues, err := periodic.GetNumaAllocatable()
			require.NoError(t, err)
			periodicQ := periodicValues[0]
			require.EqualValues(t, tc.want, periodicQ.Value())
			cached, ok := m.metaCache.GetHeadroomEntries(string(v1.ResourceMemory))
			require.True(t, ok)
			require.EqualValues(t, tc.want, cached.TotalHeadroom)
		})
	}
}

func TestMemoryOutputRecoveryRespectsTotalStep(t *testing.T) {
	m, a := memoryOutputFixture(t)
	s := outputSnapshot(1, 100, 100)
	s.CurrentHeadroom[1], s.SafeCapacity[1] = resource.MustParse("100"), resource.MustParse("100")
	a.snapshot = s
	for i := 0; i < 24; i++ {
		m.sync(context.Background())
	}
	low := s.Clone()
	low.Generation = 2
	low.SafeCapacity[0], low.SafeCapacity[1] = resource.MustParse("4"), resource.MustParse("4")
	_, err := m.ConstrainMemoryHeadroom(low)
	require.NoError(t, err)
	recovered := s.Clone()
	recovered.Generation = 3
	a.snapshot = recovered
	before, err := m.GetAllocatable()
	require.NoError(t, err)
	require.EqualValues(t, 8, before.Value())
	m.sync(context.Background())
	after, err := m.GetAllocatable()
	require.NoError(t, err)
	delta := after.DeepCopy()
	delta.Sub(before)
	require.Positive(t, delta.Value())
	require.LessOrEqual(t, delta.Value(), m.slidingWindowOptions.MaxStep.Value())
	values, err := m.GetNumaAllocatable()
	require.NoError(t, err)
	for _, q := range values {
		require.LessOrEqual(t, q.Value(), int64(14))
	}
	// A subsequent periodic cycle also spends at most one total MaxStep.
	m.sync(context.Background())
	next, err := m.GetAllocatable()
	require.NoError(t, err)
	delta = next.DeepCopy()
	delta.Sub(after)
	require.LessOrEqual(t, delta.Value(), m.slidingWindowOptions.MaxStep.Value())
	after = next
	// Repeated advice cannot spend another periodic recovery budget.
	for i := 0; i < 5; i++ {
		_, err = m.ConstrainMemoryHeadroom(recovered)
		require.NoError(t, err)
	}
	got, err := m.GetAllocatable()
	require.NoError(t, err)
	require.Equal(t, after.Value(), got.Value())
}

func TestMemoryOutputPublishedConfigurationRevokesSnapshot(t *testing.T) {
	m, a := memoryOutputFixture(t)
	live := dynamic.NewDynamicAgentConfiguration()
	live.GetDynamicConfiguration().EnableReclaim = true
	m.getReclaimOptions = generateReclaimedMemoryOptionsFunc(live)
	// The snapshot belongs to the configuration used by this advisor round.
	s := outputSnapshot(1, 100, 100)
	a.snapshot = s
	m.sync(context.Background())
	next := dynamic.NewConfiguration()
	next.EnableReclaim = false
	live.SetDynamicConfiguration(next)
	m.sync(context.Background())
	got, err := m.GetNumaAllocatable()
	require.NoError(t, err)
	q := got[0]
	require.Zero(t, q.Value(), "disable must not wait for the old snapshot to expire")
	values, err := m.ConstrainMemoryHeadroom(s)
	require.NoError(t, err)
	q = values[0]
	require.Zero(t, q.Value(), "RPC must observe the same published disable")
	live.SetDynamicConfiguration(dynamic.NewConfiguration())
	live.GetDynamicConfiguration().EnableReclaim = true
	m.sync(context.Background())
	got, err = m.GetNumaAllocatable()
	require.NoError(t, err)
	q = got[0]
	require.EqualValues(t, 10, q.Value(), "reenable recovers from the final zero baseline")
}

func TestMemoryOutputMixedRecoveryAndByteRounding(t *testing.T) {
	for _, tc := range []struct {
		name                string
		last, current, caps map[int]resource.Quantity
		wantMax             int64
	}{
		{"one decreases while another grows", map[int]resource.Quantity{0: resource.MustParse("20"), 1: resource.MustParse("4")}, map[int]resource.Quantity{0: resource.MustParse("4"), 1: resource.MustParse("100")}, map[int]resource.Quantity{0: resource.MustParse("4"), 1: resource.MustParse("100")}, 24},
		{"uneven growth", map[int]resource.Quantity{0: resource.MustParse("4"), 1: resource.MustParse("4")}, map[int]resource.Quantity{0: resource.MustParse("100"), 1: resource.MustParse("100")}, map[int]resource.Quantity{0: resource.MustParse("14"), 1: resource.MustParse("24")}, 18},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, _ := memoryOutputFixture(t)
			m.lastNUMAReportResult = tc.last
			m.setLastReportResult(memoryHeadroomTotal(tc.last))
			m.current = &types.MemoryHeadroomSnapshot{SampleStartedAt: time.Now(), CurrentHeadroom: tc.current, SafeCapacity: tc.caps, Valid: true, EnableReclaim: true}
			m.periodic = true
			total, values := m.finalize(resource.Quantity{}, tc.current)
			require.LessOrEqual(t, total.Value(), tc.wantMax)
			for n, q := range values {
				current := tc.current[n]
				require.LessOrEqual(t, q.Value(), current.Value())
				cap := tc.caps[n]
				require.LessOrEqual(t, q.Value(), cap.Value())
				last := tc.last[n]
				require.LessOrEqual(t, q.Value()-last.Value(), int64(10))
			}
		})
	}
	// TiB-scale multiplication must not overflow, and integer rounding may only
	// reduce the budget (never round a constrained total upward).
	values := map[int]resource.Quantity{0: resource.MustParse("8Ti"), 1: resource.MustParse("8Ti")}
	limit := resource.MustParse("1Ti")
	limitMemoryHeadroomTotal(values, limit)
	total := memoryHeadroomTotal(values)
	require.Equal(t, limit.Value(), total.Value())
	values = map[int]resource.Quantity{0: resource.MustParse("3"), 1: resource.MustParse("3")}
	limitMemoryHeadroomTotal(values, resource.MustParse("5"))
	total = memoryHeadroomTotal(values)
	require.EqualValues(t, 4, total.Value())
	limitMemoryHeadroomTotal(values, resource.Quantity{})
	total = memoryHeadroomTotal(values)
	require.Zero(t, total.Value())
}

type failingMemoryOutputCache struct {
	metacache.MetaCache
	fail bool
}

func (c *failingMemoryOutputCache) SetHeadroomEntries(name string, info *types.HeadroomInfo) error {
	if c.fail {
		return errors.New("headroom publication failed")
	}
	return c.MetaCache.SetHeadroomEntries(name, info)
}

func TestMemoryOutputPublicationFailureKeepsCommittedBaseline(t *testing.T) {
	m, _ := memoryOutputFixture(t)
	cache := &failingMemoryOutputCache{MetaCache: m.metaCache, fail: true}
	m.metaCache = cache
	s := outputSnapshot(1, 100, 4)
	_, err := m.ConstrainMemoryHeadroom(s)
	require.Error(t, err)
	got, err := m.GetAllocatable()
	require.NoError(t, err)
	require.EqualValues(t, 100, got.Value(), "failed publication cannot advance the committed baseline")
	info, ok := cache.GetHeadroomEntries(string(v1.ResourceMemory))
	require.True(t, ok)
	require.EqualValues(t, 100, info.TotalHeadroom)
	cache.fail = false
	_, err = m.ConstrainMemoryHeadroom(s)
	require.NoError(t, err)
	got, err = m.GetAllocatable()
	require.NoError(t, err)
	require.EqualValues(t, 4, got.Value())
}

func TestMemoryOutputMinStepAndNoCrossNUMARefill(t *testing.T) {
	m, _ := memoryOutputFixture(t)
	m.lastNUMAReportResult = map[int]resource.Quantity{0: resource.MustParse("4"), 1: resource.MustParse("20")}
	m.current = &types.MemoryHeadroomSnapshot{Generation: 1, SampleStartedAt: time.Now(), EnableReclaim: true, Valid: true, CurrentHeadroom: map[int]resource.Quantity{0: resource.MustParse("12"), 1: resource.MustParse("20")}, SafeCapacity: map[int]resource.Quantity{0: resource.MustParse("12"), 1: resource.MustParse("20")}}
	m.periodic = true
	total, values := m.finalize(resource.Quantity{}, map[int]resource.Quantity{0: resource.MustParse("12"), 1: resource.MustParse("20")})
	q := values[0]
	require.EqualValues(t, 4, q.Value(), "an increase smaller than minStep stays unchanged")
	require.EqualValues(t, 24, total.Value())
	m.current.SafeCapacity[1] = resource.Quantity{}
	total, values = m.finalize(resource.Quantity{}, map[int]resource.Quantity{0: resource.MustParse("12"), 1: resource.MustParse("20")})
	q = values[0]
	require.EqualValues(t, 4, q.Value())
	q = values[1]
	require.Zero(t, q.Value())
	require.EqualValues(t, 4, total.Value(), "truncated NUMA capacity is never reallocated elsewhere")
}
