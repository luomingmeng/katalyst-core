/*
Copyright 2026 The Katalyst Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software

	distributed under the License is distributed on an "AS IS" BASIS,

WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package server

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/kubewharf/katalyst-core/pkg/agent/qrm-plugins/advisorsvc"
	"github.com/kubewharf/katalyst-core/pkg/agent/qrm-plugins/memory/dynamicpolicy/memoryadvisor"
	memoryresource "github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/plugin/qosaware/reporter/manager/resource"
	hmadvisor "github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/plugin/qosaware/resource"
	"github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/types"
	"github.com/kubewharf/katalyst-core/pkg/metaserver"
	"github.com/kubewharf/katalyst-core/pkg/metaserver/agent"
	"github.com/kubewharf/katalyst-core/pkg/metrics"
	"github.com/kubewharf/katalyst-core/pkg/util/machine"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

type outputRoundAdvisor struct {
	snapshot *types.MemoryHeadroomSnapshot
	result   *types.InternalMemoryCalculationResult
}

func (a *outputRoundAdvisor) UpdateAndGetAdvice(context.Context) (interface{}, error) {
	return a.result, nil
}
func (*outputRoundAdvisor) Run(context.Context) {}
func (a *outputRoundAdvisor) GetHeadroom() (resource.Quantity, map[int]resource.Quantity, error) {
	return resource.Quantity{}, a.snapshot.CurrentHeadroom, nil
}
func (a *outputRoundAdvisor) GetMemoryHeadroomSnapshot() *types.MemoryHeadroomSnapshot {
	return a.snapshot.Clone()
}

type outputRoundWrapper struct{ advisor *outputRoundAdvisor }

func (*outputRoundWrapper) Run(context.Context) {}
func (a *outputRoundWrapper) GetSubAdvisor(types.QoSResourceName) (hmadvisor.SubResourceAdvisor, error) {
	return a.advisor, nil
}

func TestMemoryGetAdviceUsesCurrentOutputSnapshot(t *testing.T) {
	s := &types.MemoryHeadroomSnapshot{Generation: 1, SampleStartedAt: time.Now(), CurrentHeadroom: map[int]resource.Quantity{0: resource.MustParse("100"), 1: resource.MustParse("100")}, SafeCapacity: map[int]resource.Quantity{0: resource.MustParse("100"), 1: resource.MustParse("100")}, EnableReclaim: true, Valid: true}
	advisor := &outputRoundAdvisor{snapshot: s}
	ms := newTestMemoryServer(t, advisor, nil)
	conf := generateTestMemoryAdvisorConfiguration(t)
	conf.GetDynamicConfiguration().EnableReclaim = true
	conf.HeadroomReporterSyncPeriod = 10 * time.Millisecond
	conf.HeadroomReporterSlidingWindowTime = 10 * time.Millisecond
	conf.HeadroomReporterSlidingWindowMinStep[v1.ResourceMemory] = resource.Quantity{}
	conf.HeadroomReporterSlidingWindowMaxStep[v1.ResourceMemory] = resource.MustParse("100")
	topo, err := machine.GenerateDummyCPUTopology(8, 1, 2)
	require.NoError(t, err)
	meta := &metaserver.MetaServer{MetaAgent: &agent.MetaAgent{KatalystMachineInfo: &machine.KatalystMachineInfo{CPUTopology: topo}}}
	manager, err := memoryresource.NewMemoryHeadroomManager(metrics.DummyMetrics{}, meta, ms.metaCache, conf, &outputRoundWrapper{advisor})
	require.NoError(t, err)
	ms.headroomResourceManager = manager
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { manager.Run(ctx); close(done) }()
	defer cancel()
	require.Eventually(t, func() bool { v, e := manager.GetNumaAllocatable(); q := v[0]; return e == nil && q.Value() == 100 }, time.Second, time.Millisecond)
	cancel()
	<-done
	s = s.Clone()
	s.Generation = 2
	s.SampleStartedAt = time.Now()
	s.ReservedForReport = resource.MustParse("40")
	advisor.result = &types.InternalMemoryCalculationResult{HeadroomSnapshot: s}
	resp, err := ms.GetAdvice(context.Background(), &advisorsvc.GetAdviceRequest{})
	require.NoError(t, err)
	require.Equal(t, map[int]int64{0: 80, 1: 80}, readOutputHeadroom(t, resp), "current RPC reserve must bound the same logical supply as periodic reporting")
	s.Generation = 3
	s.ReservedForReport = resource.Quantity{}
	s.SafeCapacity[0] = resource.MustParse("4")
	advisor.result = &types.InternalMemoryCalculationResult{HeadroomSnapshot: s, ExtraEntries: []types.ExtraMemoryAdvices{{CgroupPath: "/reclaimed-0", Values: map[string]string{string(memoryadvisor.ControlKnobKeyMemoryLimitInBytes): "4"}}}}
	resp, err = ms.GetAdvice(context.Background(), &advisorsvc.GetAdviceRequest{})
	require.NoError(t, err)
	values := readOutputHeadroom(t, resp)
	require.Equal(t, map[int]int64{0: 4, 1: 80}, values, "same RPC round caps the old reporter candidate and cannot raise the other NUMA")
	cached, ok := ms.metaCache.GetHeadroomEntries(string(v1.ResourceMemory))
	require.True(t, ok)
	require.EqualValues(t, 84, cached.TotalHeadroom)
	s.Generation = 4
	s.SafeCapacity[0] = resource.Quantity{}
	s.Valid = false
	resp, err = ms.GetAdvice(context.Background(), &advisorsvc.GetAdviceRequest{})
	require.NoError(t, err)
	require.Equal(t, map[int]int64{0: 0, 1: 0}, readOutputHeadroom(t, resp))
	advisor.result.HeadroomSnapshot = s.Clone()
	advisor.result.HeadroomSnapshot.Generation = 2
	_, err = ms.GetAdvice(context.Background(), &advisorsvc.GetAdviceRequest{})
	require.Error(t, err, "obsolete advice must not publish headroom with older limit advice")
}
func readOutputHeadroom(t *testing.T, resp *advisorsvc.GetAdviceResponse) map[int]int64 {
	t.Helper()
	for _, e := range resp.ExtraEntries {
		if raw, ok := e.CalculationResult.Values[string(memoryadvisor.ControlKnobKeyMemoryNUMAHeadroom)]; ok {
			var values map[int]int64
			require.NoError(t, json.Unmarshal([]byte(raw), &values))
			return values
		}
	}
	t.Fatal("response missing memory headroom")
	return nil
}
