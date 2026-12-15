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
	"reflect"
	"time"

	"k8s.io/apimachinery/pkg/util/sets"

	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	evictionconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic/adminqos/eviction"
	"github.com/kubewharf/katalyst-core/pkg/metrics"
)

// systemPressureDetector keeps sampling and lifecycle ownership together.
// Stateless detectors omit reset; detectors without dynamic inputs omit
// configChanged. The single sampling worker owns callbacks and timer state;
// result readers only consume fields published under the plugin lock.
type systemPressureDetector struct {
	source        string
	prepare       func(context.Context, *SystemPressureEvictionPlugin, *dynamic.Configuration) func(*SystemPressureEvictionPlugin)
	inactive      func(*SystemPressureEvictionPlugin)
	publish       func(*SystemPressureEvictionPlugin, *SystemPressureEvictionPlugin)
	sample        func(context.Context, *SystemPressureEvictionPlugin, *dynamic.Configuration) (systemPressureResult, error)
	valid         func(*SystemPressureEvictionPlugin, *dynamic.Configuration, time.Time) bool
	result        systemPressureResult
	sampled       bool
	sampledAt     time.Time
	reset         func(*SystemPressureEvictionPlugin)
	configChanged func(*dynamic.Configuration, *dynamic.Configuration) bool
}

// Each source is defined once here so sampling, config invalidation and state
// cleanup cannot acquire separate source-specific branches.
func systemPressureDetectors() []systemPressureDetector {
	return []systemPressureDetector{
		{
			source: evictionconfig.SystemEvictionTriggerKubeletAllocatableMemory,
			prepare: func(ctx context.Context, s *SystemPressureEvictionPlugin, conf *dynamic.Configuration) func(*SystemPressureEvictionPlugin) {
				config, err := s.prepareKubeletMemoryConfig(ctx, conf)
				return func(worker *SystemPressureEvictionPlugin) {
					worker.kubeletConfig, worker.kubeletConfigError = config, err
				}
			},
			inactive: func(s *SystemPressureEvictionPlugin) {
				_ = s.emitter.StoreInt64(metricsNameKubeletMemoryConfigError, 0, metrics.MetricTypeNameRaw)
			},
			publish: func(s, worker *SystemPressureEvictionPlugin) {
				s.kubeletConfig, s.kubeletConfigError = worker.kubeletConfig, worker.kubeletConfigError
				s.kubeletDecision = worker.kubeletDecision
			},
			sample: func(_ context.Context, s *SystemPressureEvictionPlugin, conf *dynamic.Configuration) (systemPressureResult, error) {
				return s.detectKubeletMemoryPressure(conf)
			},
			valid: (*SystemPressureEvictionPlugin).kubeletMemoryDecisionIsFresh,
			reset: func(s *SystemPressureEvictionPlugin) { s.kubeletDecision = nil },
			configChanged: func(old, next *dynamic.Configuration) bool {
				return !reflect.DeepEqual(old.SystemKubeletMemoryReserveOverride, next.SystemKubeletMemoryReserveOverride) ||
					!reflect.DeepEqual(old.SystemKubeletMemoryHardThresholdOverride, next.SystemKubeletMemoryHardThresholdOverride)
			},
		},
		{
			source: evictionconfig.SystemEvictionTriggerSystemKswapdSteal,
			publish: func(s, worker *SystemPressureEvictionPlugin) {
				s.kswapdStealPreviousCycle = worker.kswapdStealPreviousCycle
				s.kswapdStealPreviousCycleTime = worker.kswapdStealPreviousCycleTime
				s.kswapdStealRateExceedStartTime = worker.kswapdStealRateExceedStartTime
			},
			sample: func(_ context.Context, s *SystemPressureEvictionPlugin, conf *dynamic.Configuration) (systemPressureResult, error) {
				return s.detectSystemKswapdStealPressure(conf)
			},
			reset: (*SystemPressureEvictionPlugin).resetKswapdPressure,
			configChanged: func(old, next *dynamic.Configuration) bool {
				return old.SystemKswapdRateThreshold != next.SystemKswapdRateThreshold ||
					old.SystemKswapdRateExceedDurationThreshold != next.SystemKswapdRateExceedDurationThreshold
			},
		},
		{
			source:  evictionconfig.SystemEvictionTriggerSystemWatermark,
			publish: func(s, worker *SystemPressureEvictionPlugin) { s.watermarkSampleTime = worker.watermarkSampleTime },
			sample: func(_ context.Context, s *SystemPressureEvictionPlugin, conf *dynamic.Configuration) (systemPressureResult, error) {
				return s.detectSystemWatermarkPressure(conf)
			},
			valid: (*SystemPressureEvictionPlugin).systemWatermarkSampleIsFresh,
			reset: func(s *SystemPressureEvictionPlugin) { s.watermarkSampleTime = time.Time{} },
			configChanged: func(old, next *dynamic.Configuration) bool {
				return old.SystemFreeMemoryThresholdMinimum != next.SystemFreeMemoryThresholdMinimum ||
					old.SystemWatermarkReclaimedReclaimableFactor != next.SystemWatermarkReclaimedReclaimableFactor ||
					old.SystemWatermarkFullReclaimableFactor != next.SystemWatermarkFullReclaimableFactor
			},
		},
		{
			source:  evictionconfig.SystemEvictionTriggerWorkloadMemPSI,
			publish: func(s, worker *SystemPressureEvictionPlugin) { s.workloadPSIStates = worker.workloadPSIStates },
			sample: func(ctx context.Context, s *SystemPressureEvictionPlugin, _ *dynamic.Configuration) (systemPressureResult, error) {
				return s.detectWorkloadMemPSI(ctx)
			},
			reset: func(s *SystemPressureEvictionPlugin) { s.workloadPSIStates = nil },
		},
	}
}

func (d *systemPressureDetector) collect(ctx context.Context, s *SystemPressureEvictionPlugin, conf *dynamic.Configuration) (systemPressureResult, error) {
	if err := ctx.Err(); err != nil {
		// This attempted sample is unavailable, not the descriptor's previous
		// result. Revoke source-owned observations just like other invalid samples.
		d.result, d.sampled = systemPressureResult{}, true
		if d.reset != nil {
			d.reset(s)
		}
		return d.result, err
	}
	result, err := d.sample(ctx, s, conf)
	if ctx.Err() != nil {
		// Cooperative I/O may return after its deadline. Do not publish a late
		// pressure decision even when that operation returned no error.
		result = systemPressureResult{}
		if d.reset != nil {
			d.reset(s)
		}
		if err == nil {
			err = ctx.Err()
		}
	}
	d.result, d.sampled = result, true
	return result, err
}

// Revalidation can only revoke this round's result. It never samples again or
// promotes recovered pressure until the next detection round.
func (d *systemPressureDetector) revalidate(s *SystemPressureEvictionPlugin, conf *dynamic.Configuration, now time.Time) bool {
	if !d.sampled {
		return false
	}
	age := now.Sub(d.sampledAt)
	expired := !d.sampledAt.IsZero() && (age < 0 || age > time.Duration(syncTolerationTurns)*s.syncPeriod)
	if !expired && (d.valid == nil || d.valid(s, conf, now)) {
		return false
	}
	d.result, d.sampled = systemPressureResult{}, false
	return true
}

func (d *systemPressureDetector) invalidate(s *SystemPressureEvictionPlugin, old, next *dynamic.Configuration,
	oldSources, nextSources sets.String,
) {
	d.result, d.sampled = systemPressureResult{}, false
	if d.reset == nil {
		return
	}
	// Moving a source between policies preserves continuous samples. Reset
	// on enablement or input changes so a new run cannot inherit old timers.
	if old == nil || old.EnableSystemLevelEviction != next.EnableSystemLevelEviction ||
		oldSources.Has(d.source) != nextSources.Has(d.source) ||
		(d.configChanged != nil && d.configChanged(old, next)) {
		d.reset(s)
	}
}

func systemDetectionConfigChanged(old, next *dynamic.Configuration) bool {
	if old == nil || old.EnableSystemLevelEviction != next.EnableSystemLevelEviction ||
		!reflect.DeepEqual(old.SystemEvictionPolicy, next.SystemEvictionPolicy) ||
		!reflect.DeepEqual(old.SystemReclaimedEvictionPolicy, next.SystemReclaimedEvictionPolicy) {
		return true
	}
	for _, detector := range systemPressureDetectors() {
		if detector.configChanged != nil && detector.configChanged(old, next) {
			return true
		}
	}
	return false
}
