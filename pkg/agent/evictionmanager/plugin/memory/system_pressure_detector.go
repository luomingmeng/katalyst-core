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
	"reflect"
	"time"

	"k8s.io/apimachinery/pkg/util/sets"

	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	evictionconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic/adminqos/eviction"
)

// systemPressureDetector keeps sampling and lifecycle ownership together.
// Stateless detectors omit reset; detectors without dynamic inputs omit
// configChanged. Callbacks run under the plugin lock.
type systemPressureDetector struct {
	source        string
	sample        func(*SystemPressureEvictionPlugin, *dynamic.Configuration) (systemPressureResult, error)
	reset         func(*SystemPressureEvictionPlugin)
	configChanged func(*dynamic.Configuration, *dynamic.Configuration) bool
}

// Each source is defined once here so sampling, config invalidation and state
// cleanup cannot acquire separate source-specific branches.
func systemPressureDetectors() []systemPressureDetector {
	return []systemPressureDetector{
		{
			source: evictionconfig.SystemEvictionTriggerSystemKswapdSteal,
			sample: func(s *SystemPressureEvictionPlugin, conf *dynamic.Configuration) (systemPressureResult, error) {
				return s.detectSystemKswapdStealPressure(conf, time.Now())
			},
			reset: (*SystemPressureEvictionPlugin).resetKswapdPressure,
			configChanged: func(old, next *dynamic.Configuration) bool {
				return old.SystemKswapdRateThreshold != next.SystemKswapdRateThreshold ||
					old.SystemKswapdRateExceedDurationThreshold != next.SystemKswapdRateExceedDurationThreshold
			},
		},
		{
			source: evictionconfig.SystemEvictionTriggerSystemWatermark,
			sample: (*SystemPressureEvictionPlugin).detectSystemWatermarkPressure,
			configChanged: func(old, next *dynamic.Configuration) bool {
				return old.SystemFreeMemoryThresholdMinimum != next.SystemFreeMemoryThresholdMinimum
			},
		},
		{
			source: evictionconfig.SystemEvictionTriggerWorkloadMemPSI,
			sample: func(s *SystemPressureEvictionPlugin, _ *dynamic.Configuration) (systemPressureResult, error) {
				return s.detectWorkloadMemPSI()
			},
			reset: func(s *SystemPressureEvictionPlugin) { s.workloadPSIStates = nil },
		},
	}
}

func (d systemPressureDetector) invalidate(s *SystemPressureEvictionPlugin, old, next *dynamic.Configuration,
	oldSources, nextSources sets.String,
) {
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
