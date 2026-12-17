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
package memory

import (
	"context"
	"fmt"
	"testing"
	"time"

	apiconsts "github.com/kubewharf/katalyst-api/pkg/consts"
	cpuconsts "github.com/kubewharf/katalyst-core/pkg/agent/qrm-plugins/cpu/consts"
	"github.com/kubewharf/katalyst-core/pkg/agent/qrm-plugins/memory/dynamicpolicy/memoryadvisor"
	"github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/plugin/qosaware/resource/memory/headroompolicy"
	"github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/types"
	"github.com/kubewharf/katalyst-core/pkg/config"
	"github.com/kubewharf/katalyst-core/pkg/metaserver/agent/metric"
	"github.com/kubewharf/katalyst-core/pkg/metrics"
	"github.com/kubewharf/katalyst-core/pkg/util/reclaim"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
)

type snapshotPolicy struct {
	headroompolicy.HeadroomPolicy
	err    error
	values map[int]resource.Quantity
}

func (p *snapshotPolicy) GetHeadroom() (resource.Quantity, map[int]resource.Quantity, error) {
	return resource.Quantity{}, p.values, p.err
}

type snapshotGuard struct{}

func (*snapshotGuard) Reconcile(*types.MemoryPressureStatus) error { return nil }
func (*snapshotGuard) GetAdvices() types.InternalMemoryCalculationResult {
	return types.InternalMemoryCalculationResult{}
}

func TestMemoryHeadroomSnapshotTargetsAndReadLimits(t *testing.T) {
	for _, tc := range []struct {
		name            string
		target          int64
		limit           uint64
		rate            float64
		want            int64
		missing, failed bool
	}{
		{name: "lower target", target: 40, limit: 100, rate: 2, want: 80},
		{name: "lower applied", target: 100, limit: 40, rate: 2, want: 80},
		{name: "zero target", target: 0, limit: 100, rate: 2, want: 0},
		{name: "disabled oversold", target: 40, limit: 100, rate: 0, want: 40},
		{name: "unlimited applied", target: 40, limit: ^uint64(0), rate: 1, want: 40},
		{name: "invalid target", target: -1, limit: 100, rate: 1, failed: true},
		{name: "read failure", target: 40, limit: 100, rate: 1, missing: true, failed: true},
		{name: "half consumer share", target: 40, limit: 100, rate: 2, want: 40},
		{name: "zero consumer share", target: 40, limit: 100, rate: 2, want: 0},
		{name: "missing target", target: 40, limit: 100, rate: 2, failed: true},
		{name: "guard failure", target: 40, limit: 100, rate: 2, failed: true},
		{name: "multiple roots", target: 40, limit: 100, rate: 2, failed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fetcher := metric.NewFakeMetricsFetcher(metrics.DummyMetrics{})
			ra, cache := newTestMemoryAdvisor(t, nil, t.TempDir(), t.TempDir(), fetcher, nil)
			conf := ra.conf.GetDynamicConfiguration()
			conf.EnableReclaim = true
			conf.MemoryGuardConfiguration.Enable = true
			conf.MemoryUtilBasedConfiguration.MaxOversoldRate = tc.rate
			ra.guardPlugin = &snapshotGuard{}
			ra.headroomPolices = []headroompolicy.HeadroomPolicy{&snapshotPolicy{values: map[int]resource.Quantity{0: resource.MustParse("100")}}}
			path := "/memory-headroom-test-0"
			// Use a distinct named consumer and release only this test's registration.
			regConf := config.NewConfiguration()
			regConf.ReclaimRelativeRootCgroupPath = "/memory-headroom-test"
			require.NoError(t, reclaim.RegisterNamedGenericConsumer("memory-headroom-test", regConf, ra.metaServer.KatalystMachineInfo))
			defer reclaim.UnregisterConsumer("memory-headroom-test")
			conf.ReclaimedPercentageByConsumer["memory-headroom-test"] = 100
			ra.numaHeadroomPaths = map[int][]string{0: {path, path}}
			require.NoError(t, cache.SetContainerInfo("bound", "main", &types.ContainerInfo{PodUID: "bound", ContainerName: "main", QoSLevel: apiconsts.PodAnnotationQoSLevelReclaimedCores, Annotations: map[string]string{cpuconsts.CPUStateAnnotationKeyNUMAHint: "0"}}))
			reads := 0
			ra.headroomLimitReader = func(p string) (uint64, error) {
				reads++
				require.Equal(t, path, p)
				if tc.missing {
					return 0, fmt.Errorf("missing")
				}
				return tc.limit, nil
			}
			s := ra.newHeadroomSnapshot(time.Now(), conf)
			guardOK := true
			advices := []types.ExtraMemoryAdvices{{CgroupPath: path, Values: map[string]string{string(memoryadvisor.ControlKnobKeyMemoryLimitInBytes): fmt.Sprint(tc.target)}}}
			switch tc.name {
			case "half consumer share":
				conf.ReclaimedPercentageByConsumer["memory-headroom-test"] = 50
			case "zero consumer share":
				conf.ReclaimedPercentageByConsumer["memory-headroom-test"] = 0
			case "missing target":
				advices = nil
			case "guard failure":
				guardOK = false
			case "multiple roots":
				ra.numaHeadroomPaths[0] = append(ra.numaHeadroomPaths[0], "/other-budget")
			}
			err := ra.completeHeadroomSnapshot(s, conf, guardOK, advices)
			if tc.failed {
				require.Error(t, err)
				require.False(t, s.Valid)
				return
			}
			require.NoError(t, err)
			require.True(t, s.Valid)
			q := s.SafeCapacity[0]
			require.EqualValues(t, tc.want, q.Value())
			require.Equal(t, 1, reads, "duplicate budget paths must not be read twice")
			ra.headroomSnapshot = s
			clone := ra.GetMemoryHeadroomSnapshot()
			clone.CurrentHeadroom[0] = resource.MustParse("999")
			q = ra.GetMemoryHeadroomSnapshot().CurrentHeadroom[0]
			require.EqualValues(t, 100, q.Value())
		})
	}
}

func TestMemoryHeadroomFailedUpdateClearsPositiveSnapshot(t *testing.T) {
	fetcher := metric.NewFakeMetricsFetcher(metrics.DummyMetrics{})
	ra, _ := newTestMemoryAdvisor(t, nil, t.TempDir(), t.TempDir(), fetcher, nil)
	ra.headroomSnapshot = &types.MemoryHeadroomSnapshot{Generation: 1, Valid: true, CurrentHeadroom: map[int]resource.Quantity{0: resource.MustParse("100")}}
	value, err := ra.UpdateAndGetAdvice(context.Background())
	require.NoError(t, err)
	result := value.(*types.InternalMemoryCalculationResult)
	require.False(t, result.HeadroomSnapshot.Valid)
	require.Empty(t, result.ExtraEntries)
	q := result.HeadroomSnapshot.CurrentHeadroom[0]
	require.Zero(t, q.Value())
}
