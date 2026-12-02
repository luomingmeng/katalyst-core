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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/sets"

	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	evictionconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic/adminqos/eviction"
	"github.com/kubewharf/katalyst-core/pkg/util/syntax"
)

func TestSystemPressureDetectorLifecycleExtension(t *testing.T) {
	// A new source must get the same lifecycle rules without being named in
	// the coordinator or depending on either built-in stateful detector.
	const source = "additional-pressure-source"
	for _, tt := range []struct {
		name                    string
		oldEnabled, nextEnabled bool
		oldReferenced           bool
		nextReferenced          bool
		configChanged           bool
		wantReset               bool
	}{
		{name: "continuous", oldEnabled: true, nextEnabled: true, oldReferenced: true, nextReferenced: true},
		{name: "removed", oldEnabled: true, nextEnabled: true, oldReferenced: true, wantReset: true},
		{name: "added", oldEnabled: true, nextEnabled: true, nextReferenced: true, wantReset: true},
		{name: "disabled", oldEnabled: true, oldReferenced: true, wantReset: true},
		{name: "enabled", nextEnabled: true, nextReferenced: true, wantReset: true},
		{name: "parameters changed", oldEnabled: true, nextEnabled: true, oldReferenced: true, nextReferenced: true, configChanged: true, wantReset: true},
		{name: "unreferenced parameters changed", oldEnabled: true, nextEnabled: true, configChanged: true, wantReset: true},
		{name: "unreferenced unchanged", oldEnabled: true, nextEnabled: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old, next := dynamic.NewConfiguration(), dynamic.NewConfiguration()
			old.EnableSystemLevelEviction, next.EnableSystemLevelEviction = tt.oldEnabled, tt.nextEnabled
			oldSources, nextSources := sets.NewString(), sets.NewString()
			if tt.oldReferenced {
				oldSources.Insert(source)
			}
			if tt.nextReferenced {
				nextSources.Insert(source)
			}
			p := &SystemPressureEvictionPlugin{}
			resets := 0
			detector := systemPressureDetector{
				source: source,
				reset: func(got *SystemPressureEvictionPlugin) {
					require.Same(t, p, got)
					resets++
				},
				configChanged: func(*dynamic.Configuration, *dynamic.Configuration) bool { return tt.configChanged },
			}
			detector.invalidate(p, old, next, oldSources, nextSources)
			if tt.wantReset {
				require.Equal(t, 1, resets)
			} else {
				require.Zero(t, resets)
			}
		})
	}
}

func TestSystemPressureDetectorsCoverPolicySources(t *testing.T) {
	expr, err := evictionconfig.ParseSystemEvictionPolicy("system-kswapd-steal || system-watermark || workload-mem-psi")
	require.NoError(t, err)
	var sources []string
	for _, detector := range systemPressureDetectors() {
		require.NotNil(t, detector.sample, detector.source)
		require.NotContains(t, sources, detector.source)
		sources = append(sources, detector.source)
	}
	require.Equal(t, expr.Sources(), sources, "keep the existing sorted sampling order")
}

func TestSystemPressureDetectorInitialAndStatelessInvalidation(t *testing.T) {
	p := &SystemPressureEvictionPlugin{}
	next := dynamic.NewConfiguration()
	resets := 0
	detector := systemPressureDetector{
		source: "additional-pressure-source",
		reset:  func(*SystemPressureEvictionPlugin) { resets++ },
		configChanged: func(old, next *dynamic.Configuration) bool {
			t.Fatal("initialization must reset without comparing an absent old config")
			return false
		},
	}
	detector.invalidate(p, nil, next, sets.NewString(), sets.NewString())
	require.Equal(t, 1, resets)
	detector.reset = nil
	detector.invalidate(p, nil, next, sets.NewString(), sets.NewString())
	require.Equal(t, 1, resets, "stateless detectors need no reset")
}

func TestSystemPressureDetectorConfigInvalidation(t *testing.T) {
	for _, tt := range []struct {
		name       string
		change     func(*dynamic.Configuration)
		wantReset  bool
		wantChange bool
	}{
		{name: "unchanged"},
		{name: "watermark", change: func(c *dynamic.Configuration) { c.SystemFreeMemoryThresholdMinimum++ }, wantChange: true},
		{name: "kswapd rate", change: func(c *dynamic.Configuration) { c.SystemKswapdRateThreshold++ }, wantReset: true, wantChange: true},
		{name: "kswapd duration", change: func(c *dynamic.Configuration) { c.SystemKswapdRateExceedDurationThreshold++ }, wantReset: true, wantChange: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old := dynamic.NewConfiguration()
			old.EnableSystemLevelEviction = true
			old.SystemEvictionPolicy = exprPtr("workload-mem-psi || system-kswapd-steal || system-watermark")
			next := syntax.DeepCopy(old).(*dynamic.Configuration)
			if tt.change != nil {
				tt.change(next)
			}
			require.Equal(t, tt.wantChange, systemDetectionConfigChanged(old, next))
			start := time.Now()
			p := &SystemPressureEvictionPlugin{
				workloadPSIStates:              map[string]workloadPSIState{"root": {since: start}},
				kswapdStealPreviousCycleTime:   start,
				kswapdStealRateExceedStartTime: &start,
				evictionTriggered:              true,
				reclaimedEvictionTriggered:     true,
				detectionTime:                  start,
				detectionGeneration:            10,
			}
			p.invalidateSystemDetection(old, next)
			require.Equal(t, start, p.workloadPSIStates["root"].since, "unrelated detector parameters preserve PSI")
			if tt.wantReset {
				require.True(t, p.kswapdStealPreviousCycleTime.IsZero())
				require.Nil(t, p.kswapdStealRateExceedStartTime)
			} else {
				require.Equal(t, start, p.kswapdStealPreviousCycleTime)
				require.Equal(t, &start, p.kswapdStealRateExceedStartTime)
			}
			require.False(t, p.evictionTriggered)
			require.False(t, p.reclaimedEvictionTriggered)
			require.True(t, p.detectionTime.IsZero())
			require.Equal(t, uint64(11), p.detectionGeneration)
		})
	}
}
