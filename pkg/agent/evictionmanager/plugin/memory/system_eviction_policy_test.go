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
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	pluginapi "github.com/kubewharf/katalyst-api/pkg/protocol/evictionplugin/v1alpha1"
	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	evictionconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic/adminqos/eviction"
	"github.com/kubewharf/katalyst-core/pkg/consts"
	"github.com/kubewharf/katalyst-core/pkg/metaserver/agent/metric"
	metrictypes "github.com/kubewharf/katalyst-core/pkg/metaserver/agent/metric/types"
	"github.com/kubewharf/katalyst-core/pkg/metaserver/kcc"
	"github.com/kubewharf/katalyst-core/pkg/metrics"
	"github.com/kubewharf/katalyst-core/pkg/util/cgroup/common"
	"github.com/kubewharf/katalyst-core/pkg/util/general"
	utilmetric "github.com/kubewharf/katalyst-core/pkg/util/metric"
	"github.com/kubewharf/katalyst-core/pkg/util/syntax"
)

func TestInvalidSystemPolicyReadinessIsolation(t *testing.T) {
	t.Parallel()
	if *isolatedMemoryTest {
		testInvalidSystemPolicyReadinessIsolation(t)
		return
	}
	runIsolatedMemoryTest(t)
}

func testInvalidSystemPolicyReadinessIsolation(t *testing.T) {
	general.UnregisterHealthCheck(EvictionPluginNameSystemMemoryPressure)
	general.RegisterHeartbeatCheck(EvictionPluginNameSystemMemoryPressure, time.Minute, general.HealthzCheckStateNotReady, 0)
	t.Cleanup(func() { general.UnregisterHealthCheck(EvictionPluginNameSystemMemoryPressure) })
	for _, expr := range []string{"workload-mem-psi &&", "()", " ", "workload-mem-psi system-kswapd-steal"} {
		t.Run(expr, func(t *testing.T) {
			p, _, _ := newPSITest(t)
			conf := dynamic.NewConfiguration()
			conf.EnableSystemLevelEviction = true
			conf.SystemEvictionPolicy = &expr
			conf.SystemFreeMemoryThresholdMinimum = 10
			p.dynamicConfig.SetDynamicConfiguration(conf)
			fetcher := metric.NewFakeMetricsFetcher(metrics.DummyMetrics{}).(*metric.FakeMetricsFetcher)
			p.metaServer.MetricsFetcher = fetcher
			fetcher.SetNodeMetric(consts.MetricMemTotalSystem, freshSystemMetric(100))
			fetcher.SetNodeMetric(consts.MetricMemFreeSystem, freshSystemMetric(100))
			fetcher.SetNodeMetric(consts.MetricMemScaleFactorSystem, freshSystemMetric(0))
			p.detectSystemPressures(context.Background())
			require.Error(t, p.evictionPolicy.err)
			require.Equal(t, actionNoop, p.evictionAction())
			require.Empty(t, p.workloadPSIStates)
			require.True(t, general.GetRegisterReadinessCheckResult()[general.HealthzCheckName(EvictionPluginNameSystemMemoryPressure)].Ready)
			// Repeated refreshes reuse the diagnostic instead of parsing/logging
			// the same invalid publication every sampling cycle.
			parseErr := p.evictionPolicy.err
			p.refreshDetectionConfig(conf)
			require.Same(t, parseErr, p.evictionPolicy.err)
			fetcher.SetNodeMetric(consts.MetricMemFreeSystem, freshSystemMetric(0))
			p.detectSystemPressures(context.Background())
			require.Equal(t, actionReclaimedEviction, p.evictionAction())
			require.True(t, general.GetRegisterReadinessCheckResult()[general.HealthzCheckName(EvictionPluginNameSystemMemoryPressure)].Ready)
			p.metaServer.MetricsFetcher = metric.NewFakeMetricsFetcher(metrics.DummyMetrics{})
			p.detectSystemPressures(context.Background())
			require.False(t, general.GetRegisterReadinessCheckResult()[general.HealthzCheckName(EvictionPluginNameSystemMemoryPressure)].Ready)
		})
	}
}

func TestInvalidSystemPolicyHotCorrection(t *testing.T) {
	t.Parallel()
	if *isolatedMemoryTest {
		testInvalidSystemPolicyHotCorrection(t)
		return
	}
	runIsolatedMemoryTest(t)
}

func testInvalidSystemPolicyHotCorrection(t *testing.T) {
	mockey.PatchConvey("invalid policy blocks full eviction while PSI reclaim stays active", t, func() {
		mockey.Mock(common.CheckCgroup2UnifiedMode).Return(true).Build()
		mockey.Mock(common.GetAbsCgroupPath).To(func(_, path string) string { return path }).Build()
		p, f, root := newPSITest(t)
		p.memPressureDuration = 0
		for i := 0; i < 3; i++ {
			pod := psiPod(string(rune('a' + i)))
			f.targets = append(f.targets, metrictypes.PodMetricTarget{Pod: pod, CgroupPath: filepath.Join(root, pod.Name), MappingRevision: 1})
		}
		mf := p.metaServer.MetricsFetcher.(*metric.FakeMetricsFetcher)
		mf.SetNodeMetric(consts.MetricMemTotalSystem, freshSystemMetric(100))
		mf.SetNodeMetric(consts.MetricMemScaleFactorSystem, freshSystemMetric(0))
		mf.SetNodeMetric(consts.MetricMemFreeSystem, freshSystemMetric(100))
		conf := dynamic.NewConfiguration()
		conf.EnableSystemLevelEviction = true
		conf.SystemFreeMemoryThresholdMinimum = 0
		p.dynamicConfig.SetDynamicConfiguration(conf)
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionEviction, p.evictionAction())
		require.NotEmpty(t, p.workloadPSIStates)
		next := syntax.DeepCopy(conf).(*dynamic.Configuration)
		next.SystemEvictionPolicy = exprPtr("workload-mem-psi &&")
		p.dynamicConfig.SetDynamicConfiguration(next)
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionReclaimedEviction, p.evictionAction())
		require.NotEmpty(t, p.workloadPSIStates)
		corrected := syntax.DeepCopy(next).(*dynamic.Configuration)
		corrected.SystemEvictionPolicy = exprPtr(evictionconfig.SystemEvictionTriggerWorkloadMemPSI)
		p.memPressureDuration = 15
		p.dynamicConfig.SetDynamicConfiguration(corrected)
		p.detectSystemPressures(context.Background())
		require.NoError(t, p.evictionPolicy.err)
		require.Equal(t, actionNoop, p.evictionAction(), "changed PSI duration restarts continuous sampling")
		require.NotEmpty(t, p.workloadPSIStates)
		p.memPressureDuration = 0
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionEviction, p.evictionAction())
	})
}

type systemPolicyHookManager struct {
	kcc.DummyConfigurationManager
	hooks []kcc.ConfigurationHook
}

func (m *systemPolicyHookManager) AddConfigHook(hooks ...kcc.ConfigurationHook) {
	m.hooks = append(m.hooks, hooks...)
}

func TestWorkloadPSIEmptySample(t *testing.T) {
	t.Parallel()
	if *isolatedMemoryTest {
		testWorkloadPSIEmptySample(t)
		return
	}
	runIsolatedMemoryTest(t)
}

func testWorkloadPSIEmptySample(t *testing.T) {
	mockey.PatchConvey("an empty cgroup v2 PSI sample is an error", t, func() {
		mockey.Mock(common.CheckCgroup2UnifiedMode).Return(true).Build()
		p, _, root := newPSITest(t)
		p.readPSI = func(string, common.PressureType) (*common.MemoryPressure, error) { return nil, nil }
		action, err := p.detectWorkloadMemPSI()
		require.Error(t, err)
		require.Equal(t, systemPressureResult{}, action)
		require.NotContains(t, p.workloadPSIStates, root)
	})
}

func TestSystemPolicyHookResetsRapidChanges(t *testing.T) {
	t.Parallel()
	conf := makeConf()
	meta := makeMetaServer()
	manager := &systemPolicyHookManager{}
	meta.ConfigurationManager = manager
	p := NewSystemPressureEvictionPlugin(nil, nil, meta, nil, conf).(*SystemPressureEvictionPlugin)
	require.Len(t, manager.hooks, 1)
	old := conf.GetDynamicConfiguration()
	p.detectionConfig = old
	p.workloadPSIStates = map[string]workloadPSIState{"root": {since: time.Now()}}
	p.detectionTime = time.Now()
	p.evictionTriggered = true
	next := syntax.DeepCopy(old).(*dynamic.Configuration)
	next.SystemEvictionPolicy = exprPtr(evictionconfig.SystemEvictionPolicyDisabled)
	require.NoError(t, manager.hooks[0](context.Background(), old, next))
	require.NoError(t, manager.hooks[0](context.Background(), next, old))
	// A -> B -> A invalidates old decisions but preserves independent PSI.
	require.NotEmpty(t, p.workloadPSIStates)
	require.True(t, p.detectionTime.IsZero())
	require.Equal(t, actionNoop, p.evictionAction())
}

func exprPtr(expr string) *string { return &expr }

func TestSystemKswapdPressureReliableSamples(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"nil-time", "zero-time", "nan", "inf", "negative", "future", "stale", "rollback", "reset", "gap", "error", "low", "repeated", "same-time-changed"} {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			p, e := makeSystemPressureEvictionPlugin(makeConf())
			require.NoError(t, e)
			p.syncPeriod = 10 * time.Second
			conf := p.dynamicConfig.GetDynamicConfiguration()
			conf.SystemKswapdRateThreshold = 10
			conf.SystemKswapdRateExceedDurationThreshold = 20
			f := p.metaServer.MetricsFetcher.(*metric.FakeMetricsFetcher)
			start := time.Now().Add(-40 * time.Second)
			sample := func(value float64, at *time.Time, now time.Time) (systemPressureResult, error) {
				f.SetNodeMetric(consts.MetricMemKswapdstealSystem, utilmetric.MetricData{Value: value, Time: at})
				return p.detectSystemKswapdStealPressure(conf, now)
			}
			action, e := sample(0, &start, start)
			require.NoError(t, e)
			require.Equal(t, systemPressureResult{}, action)
			second := start.Add(10 * time.Second)
			action, e = sample(1000, &second, second)
			require.NoError(t, e)
			require.Equal(t, systemPressureResult{}, action)
			third := start.Add(20 * time.Second)
			action, e = sample(2000, &third, third)
			require.NoError(t, e)
			require.Equal(t, systemPressureResult{fullEviction: true, reclaimedEviction: true}, action)
			at := third.Add(10 * time.Second)
			now := at
			value := float64(3000)
			stamp := &at
			switch kind {
			case "nil-time":
				stamp = nil
			case "zero-time":
				stamp = &time.Time{}
			case "nan":
				value = math.NaN()
			case "inf":
				value = math.Inf(1)
			case "negative":
				value = -1
			case "future":
				now = at.Add(-time.Second)
			case "stale":
				now = at.Add(31 * time.Second)
			case "rollback":
				at = start.Add(time.Second)
			case "reset":
				value = 1
			case "gap":
				at = third.Add(31 * time.Second)
				now = at
			case "error":
				p.metaServer.MetricsFetcher = metric.NewFakeMetricsFetcher(nil)
			case "low":
				value = 2001
			case "repeated":
				at = third
				now = third.Add(time.Second)
				value = 2000
			case "same-time-changed":
				at = third
				now = third.Add(time.Second)
				value = 1
			}
			action, _ = sample(value, stamp, now)
			if kind == "error" {
				action, e = p.detectSystemKswapdStealPressure(conf, now)
				require.Error(t, e)
			}
			require.Equal(t, systemPressureResult{}, action)
			if kind != "repeated" {
				require.Nil(t, p.kswapdStealRateExceedStartTime)
			}
		})
	}
}

func TestSystemPolicyCycleAndHotUpdate(t *testing.T) {
	t.Parallel()
	if *isolatedMemoryTest {
		testSystemPolicyCycleAndHotUpdate(t)
		return
	}
	runIsolatedMemoryTest(t)
}

func testSystemPolicyCycleAndHotUpdate(t *testing.T) {
	mockey.PatchConvey("detectors feed policy independently", t, func() {
		mockey.Mock(common.CheckCgroup2UnifiedMode).Return(true).Build()
		p, f, root := newPSITest(t)
		p.memPressureDuration = 0
		for i := 0; i < 3; i++ {
			pod := psiPod(string(rune('a' + i)))
			f.targets = append(f.targets, metrictypes.PodMetricTarget{Pod: pod, CgroupPath: filepath.Join(root, pod.Name), MappingRevision: 1})
		}
		mockey.Mock(common.GetAbsCgroupPath).To(func(_, path string) string { return path }).Build()
		mf := p.metaServer.MetricsFetcher.(*metric.FakeMetricsFetcher)
		now := time.Now()
		mf.SetNodeMetric(consts.MetricMemTotalSystem, utilmetric.MetricData{Value: 100, Time: &now})
		mf.SetNodeMetric(consts.MetricMemScaleFactorSystem, utilmetric.MetricData{Value: 0, Time: &now})
		mf.SetNodeMetric(consts.MetricMemFreeSystem, utilmetric.MetricData{Value: 100, Time: &now})
		current := p.dynamicConfig.GetDynamicConfiguration()
		current.SystemFreeMemoryThresholdMinimum = 0
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionEviction, p.evictionAction())
		resp, e := p.ThresholdMet(context.Background(), nil)
		require.NoError(t, e)
		require.Equal(t, pluginapi.ThresholdMetType_HARD_MET, resp.MetType)
		// Neither a default policy nor a disabled kswapd source reads the kswapd counter.
		require.True(t, p.kswapdStealPreviousCycleTime.IsZero())
		next := syntax.DeepCopy(current).(*dynamic.Configuration)
		next.SystemEvictionPolicy = exprPtr(evictionconfig.SystemEvictionTriggerWorkloadMemPSI + " && " + evictionconfig.SystemEvictionTriggerSystemKswapdSteal)
		p.dynamicConfig.SetDynamicConfiguration(next)
		resp, e = p.ThresholdMet(context.Background(), nil)
		require.NoError(t, e)
		require.Equal(t, pluginapi.ThresholdMetType_NOT_MET, resp.MetType)
		require.NotEmpty(t, p.workloadPSIStates)
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionReclaimedEviction, p.evictionAction(), "disabled AND source blocks escalation but PSI reclaimed stage survives")
		require.True(t, p.kswapdStealPreviousCycleTime.IsZero())
		// Source failure must not erase a valid watermark decision.
		next = syntax.DeepCopy(next).(*dynamic.Configuration)
		next.SystemFreeMemoryThresholdMinimum = 200
		p.dynamicConfig.SetDynamicConfiguration(next)
		f.sourceErr = os.ErrNotExist
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionReclaimedEviction, p.evictionAction())
		// With both sources enabled, a PSI inventory failure must block AND
		// but not a separate kswapd OR group.
		next = syntax.DeepCopy(next).(*dynamic.Configuration)
		psi, kswapd := evictionconfig.SystemEvictionTriggerWorkloadMemPSI, evictionconfig.SystemEvictionTriggerSystemKswapdSteal
		next.SystemFreeMemoryThresholdMinimum = 0
		next.SystemKswapdRateThreshold = 10
		next.SystemKswapdRateExceedDurationThreshold = 0
		next.SystemEvictionPolicy = exprPtr(psi + " && " + kswapd)
		p.dynamicConfig.SetDynamicConfiguration(next)
		start := time.Now().Add(-time.Second)
		mf.SetNodeMetric(consts.MetricMemKswapdstealSystem, utilmetric.MetricData{Value: 0, Time: &start})
		p.detectSystemPressures(context.Background())
		second := time.Now()
		mf.SetNodeMetric(consts.MetricMemKswapdstealSystem, utilmetric.MetricData{Value: 1000, Time: &second})
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionNoop, p.evictionAction())
		next = syntax.DeepCopy(next).(*dynamic.Configuration)
		next.SystemEvictionPolicy = exprPtr("(" + psi + " && " + kswapd + ") || " + kswapd)
		p.dynamicConfig.SetDynamicConfiguration(next)
		p.detectSystemPressures(context.Background())
		third := time.Now()
		mf.SetNodeMetric(consts.MetricMemKswapdstealSystem, utilmetric.MetricData{Value: 2000, Time: &third})
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionEviction, p.evictionAction())
		// A disabled policy stops full eviction, not independent PSI reclaim.
		next = syntax.DeepCopy(next).(*dynamic.Configuration)
		next.SystemFreeMemoryThresholdMinimum = 0
		next.SystemEvictionPolicy = exprPtr(evictionconfig.SystemEvictionPolicyDisabled)
		p.dynamicConfig.SetDynamicConfiguration(next)
		f.sourceErr = nil
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionReclaimedEviction, p.evictionAction())
		require.NotEmpty(t, p.workloadPSIStates)
	})
}

func TestSystemPolicyPublicationDuringSampling(t *testing.T) {
	t.Parallel()
	if *isolatedMemoryTest {
		testSystemPolicyPublicationDuringSampling(t)
		return
	}
	runIsolatedMemoryTest(t)
}

func testSystemPolicyPublicationDuringSampling(t *testing.T) {
	mockey.PatchConvey("old policy cannot publish a decision", t, func() {
		mockey.Mock(common.CheckCgroup2UnifiedMode).Return(true).Build()
		p, _, _ := newPSITest(t)
		p.readPSI = func(string, common.PressureType) (*common.MemoryPressure, error) {
			next := makeConf().GetDynamicConfiguration()
			next.SystemEvictionPolicy = exprPtr(evictionconfig.SystemEvictionPolicyDisabled)
			p.dynamicConfig.SetDynamicConfiguration(next)
			return &common.MemoryPressure{}, nil
		}
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionNoop, p.evictionAction())
		require.True(t, p.detectionTime.IsZero())
	})
}

func TestSystemPolicyPublicationDuringSelection(t *testing.T) {
	t.Parallel()
	if *isolatedMemoryTest {
		testSystemPolicyPublicationDuringSelection(t)
		return
	}
	runIsolatedMemoryTest(t)
}

func testSystemPolicyPublicationDuringSelection(t *testing.T) {
	mockey.PatchConvey("selected victims cannot use an old policy", t, func() {
		p, e := makeSystemPressureEvictionPlugin(makeConf())
		require.NoError(t, e)
		conf := p.dynamicConfig.GetDynamicConfiguration()
		conf.SystemEvictionRankingMetrics = []string{"native.qos.pod"}
		p.refreshDetectionConfig(conf)
		p.detectionTime = time.Now()
		p.evictionTriggered = true
		calls := 0
		mockey.Mock((*EvictionHelper).selectTopNPodsToEvictByMetrics).To(func(_ *EvictionHelper, pods []*v1.Pod, _ uint64, _ int, _ int, _ []string, selected map[string]*v1.Pod) {
			calls++
			selected[string(pods[0].UID)] = pods[0]
			next := syntax.DeepCopy(conf).(*dynamic.Configuration)
			next.SystemEvictionPolicy = exprPtr(evictionconfig.SystemEvictionPolicyDisabled)
			p.dynamicConfig.SetDynamicConfiguration(next)
		}).Build()
		resp, e := p.GetTopEvictionPods(context.Background(), &pluginapi.GetTopEvictionPodsRequest{ActivePods: []*v1.Pod{psiPod("p")}, TopN: 1})
		require.NoError(t, e)
		require.Equal(t, 1, calls)
		require.Empty(t, resp.TargetPods)
		require.True(t, p.lastEvictionTime.IsZero(), "a discarded selection must not consume cooldown")
	})
}

func TestSystemPolicyUnavailableSourceAndKswapdCycle(t *testing.T) {
	t.Parallel()
	if *isolatedMemoryTest {
		testSystemPolicyUnavailableSourceAndKswapdCycle(t)
		return
	}
	runIsolatedMemoryTest(t)
}

func testSystemPolicyUnavailableSourceAndKswapdCycle(t *testing.T) {
	mockey.PatchConvey("unsupported PSI does not weaken AND and kswapd executes when enabled", t, func() {
		mockey.Mock(common.CheckCgroup2UnifiedMode).Return(false).Build()
		p, _, _ := newPSITest(t)
		psi, kswapd := evictionconfig.SystemEvictionTriggerWorkloadMemPSI, evictionconfig.SystemEvictionTriggerSystemKswapdSteal
		conf := p.dynamicConfig.GetDynamicConfiguration()
		conf.SystemEvictionPolicy = exprPtr(psi + " && " + kswapd)
		conf.SystemKswapdRateThreshold = 10
		conf.SystemKswapdRateExceedDurationThreshold = 0
		conf.SystemFreeMemoryThresholdMinimum = 0
		p.readPSI = func(string, common.PressureType) (*common.MemoryPressure, error) {
			t.Fatal("unsupported PSI must not execute")
			return nil, nil
		}
		f := p.metaServer.MetricsFetcher.(*metric.FakeMetricsFetcher)
		start := time.Now().Add(-10 * time.Second)
		f.SetNodeMetric(consts.MetricMemTotalSystem, utilmetric.MetricData{Value: 100, Time: &start})
		f.SetNodeMetric(consts.MetricMemScaleFactorSystem, utilmetric.MetricData{Value: 0, Time: &start})
		f.SetNodeMetric(consts.MetricMemFreeSystem, utilmetric.MetricData{Value: 100, Time: &start})
		f.SetNodeMetric(consts.MetricMemKswapdstealSystem, utilmetric.MetricData{Value: 0, Time: &start})
		p.detectSystemPressures(context.Background())
		second := time.Now()
		f.SetNodeMetric(consts.MetricMemKswapdstealSystem, utilmetric.MetricData{Value: 1000, Time: &second})
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionNoop, p.evictionAction())
		require.NotNil(t, p.kswapdStealRateExceedStartTime, "enabled kswapd really executed")
		next := syntax.DeepCopy(conf).(*dynamic.Configuration)
		next.SystemEvictionPolicy = exprPtr("(" + psi + " && " + kswapd + ") || " + kswapd)
		p.dynamicConfig.SetDynamicConfiguration(next)
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionNoop, p.evictionAction(), "a repeated sample cannot authorize a new decision")
		require.NotNil(t, p.kswapdStealRateExceedStartTime, "unchanged kswapd sampling preserves its continuous duration")
		third := time.Now()
		f.SetNodeMetric(consts.MetricMemKswapdstealSystem, utilmetric.MetricData{Value: 2000, Time: &third})
		p.detectSystemPressures(context.Background())
		require.Equal(t, actionEviction, p.evictionAction(), "independent OR group still triggers")
	})
}

func TestSystemPolicyParallelReaders(t *testing.T) {
	t.Parallel()
	p, e := makeSystemPressureEvictionPlugin(makeConf())
	require.NoError(t, e)
	p.refreshDetectionConfig(p.dynamicConfig.GetDynamicConfiguration())
	p.detectionTime = time.Now()
	p.evictionTriggered = true
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 20; n++ {
				_, _ = p.ThresholdMet(context.Background(), nil)
				_, _ = p.GetTopEvictionPods(context.Background(), &pluginapi.GetTopEvictionPodsRequest{ActivePods: []*v1.Pod{psiPod("p")}, TopN: 1})
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for n := 0; n < 20; n++ {
			next := syntax.DeepCopy(p.dynamicConfig.GetDynamicConfiguration()).(*dynamic.Configuration)
			next.SystemEvictionPolicy = exprPtr(evictionconfig.SystemEvictionPolicyDisabled)
			p.dynamicConfig.SetDynamicConfiguration(next)
			p.detectSystemPressures(context.Background())
		}
	}()
	wg.Wait()
	p.detectionTime = time.Now().Add(-4 * p.syncPeriod)
	resp, e := p.ThresholdMet(context.Background(), nil)
	require.NoError(t, e)
	require.Equal(t, pluginapi.ThresholdMetType_NOT_MET, resp.MetType)
}
