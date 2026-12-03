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
	"k8s.io/apimachinery/pkg/util/sets"

	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	evictionconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic/adminqos/eviction"
	"github.com/kubewharf/katalyst-core/pkg/util/general"
)

// systemPressureResult reports pressure signals for each eviction scope.
// Policies independently consume these signals; a later PSI stage must not
// erase the earlier reclaimed-pressure signal.
type systemPressureResult struct {
	fullEviction      bool
	reclaimedEviction bool
}

type systemPressurePolicy struct {
	source string
	expr   *evictionconfig.SystemEvictionPolicyExpr
	err    error
}

func effectiveSystemPressurePolicy(policy *string, fallback string) string {
	if policy == nil {
		return fallback
	}
	return *policy
}

func (p *systemPressurePolicy) refresh(name string, policy *string, fallback string,
	parse func(string) (*evictionconfig.SystemEvictionPolicyExpr, error),
) {
	source := effectiveSystemPressurePolicy(policy, fallback)
	if (p.expr != nil || p.err != nil) && p.source == source {
		return
	}
	p.source = source
	p.expr, p.err = parse(source)
	if p.err != nil {
		general.Errorf("invalid %s policy %q: %v", name, source, p.err)
	}
}

func (s *SystemPressureEvictionPlugin) evaluateSystemPressurePolicies() {
	resultFor := func(source string) systemPressureResult {
		for _, detector := range s.detectors {
			if detector.source == source {
				return detector.result
			}
		}
		return systemPressureResult{}
	}
	s.evictionTriggered = s.evictionPolicy.expr.Matches(func(source string) bool {
		return resultFor(source).fullEviction
	})
	s.reclaimedEvictionTriggered = s.reclaimedPolicy.expr.Matches(func(source string) bool {
		return resultFor(source).reclaimedEviction
	})
}

func systemPressureSources(full, reclaimed *evictionconfig.SystemEvictionPolicyExpr) sets.String {
	return sets.NewString(full.Sources()...).Insert(reclaimed.Sources()...)
}

// Hooks receive prepare-phase snapshots, so derive sampling enablement from
// both policies rather than the plugin cache, including rapid A -> B -> A.
func systemDetectionSources(conf *dynamic.Configuration) sets.String {
	if conf == nil || !conf.EnableSystemLevelEviction {
		return sets.NewString()
	}
	full, _ := evictionconfig.ParseSystemEvictionPolicy(
		effectiveSystemPressurePolicy(conf.SystemEvictionPolicy, evictionconfig.DefaultSystemEvictionPolicy))
	reclaimed, _ := evictionconfig.ParseSystemReclaimedEvictionPolicy(
		effectiveSystemPressurePolicy(conf.SystemReclaimedEvictionPolicy, evictionconfig.DefaultSystemReclaimedEvictionPolicy))
	return systemPressureSources(full, reclaimed)
}
