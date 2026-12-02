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

package kcc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	evictionconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic/adminqos/eviction"
	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic/crd"
)

func TestSystemEvictionPolicyPublication(t *testing.T) {
	psi, kswapd := evictionconfig.SystemEvictionTriggerWorkloadMemPSI, evictionconfig.SystemEvictionTriggerSystemKswapdSteal
	valid := psi + " && " + kswapd

	first := generateTestEvictionConfiguration(map[v1.ResourceName]float64{v1.ResourceCPU: 1.2})
	first.Spec.Config.EvictionConfig.MemoryPressureEvictionConfig.SystemEvictionPolicy = &valid
	manager := constructTestDynamicConfigManager(t, "test-node", t.TempDir(), first)
	manager.configLoader = committedConfigurationCRDLoader{source: &crd.DynamicConfigCRD{AdminQoSConfiguration: first}}
	require.NoError(t, manager.updateConfig(context.Background()))
	published := manager.conf.GetDynamicConfiguration()
	require.NotNil(t, published.SystemEvictionPolicy)
	require.Equal(t, valid, *published.SystemEvictionPolicy)

	// Malformed expressions are published as-is: publication does not validate the
	// expression, and the agent caches the policy error so full eviction stays off.
	// The reserved disabled operand is valid and disables full eviction without
	// changing the separate reclaimed policy.
	disabled := evictionconfig.SystemEvictionPolicyDisabled
	second := first.DeepCopy()
	second.Spec.Config.EvictionConfig.MemoryPressureEvictionConfig.SystemEvictionPolicy = &disabled
	manager.configLoader = committedConfigurationCRDLoader{source: &crd.DynamicConfigCRD{AdminQoSConfiguration: second}}
	require.NoError(t, manager.updateConfig(context.Background()))
	require.Equal(t, disabled, *manager.conf.GetDynamicConfiguration().SystemEvictionPolicy)

	// Removing the field restores the startup compatibility default, not the last value.
	legacy := first.DeepCopy()
	legacy.Spec.Config.EvictionConfig.MemoryPressureEvictionConfig.SystemEvictionPolicy = nil
	manager.configLoader = committedConfigurationCRDLoader{source: &crd.DynamicConfigCRD{AdminQoSConfiguration: legacy}}
	require.NoError(t, manager.updateConfig(context.Background()))
	require.Nil(t, manager.conf.GetDynamicConfiguration().SystemEvictionPolicy)
}

func TestSystemReclaimedEvictionPolicyPublication(t *testing.T) {
	for _, startup := range []*string{nil, stringPointerForPolicy("system-kswapd-steal")} {
		t.Run("startup", func(t *testing.T) {
			first := generateTestEvictionConfiguration(map[v1.ResourceName]float64{v1.ResourceCPU: 1.2})
			manager := constructTestDynamicConfigManager(t, "test-node", t.TempDir(), first)
			manager.defaultConfig.SystemReclaimedEvictionPolicy = startup
			full := "disabled"
			first.Spec.Config.EvictionConfig.MemoryPressureEvictionConfig.SystemEvictionPolicy = &full
			for _, raw := range []string{"workload-mem-psi || system-watermark", "disabled", "", "   ", "invalid"} {
				next := first.DeepCopy()
				next.Spec.Config.EvictionConfig.MemoryPressureEvictionConfig.SystemReclaimedEvictionPolicy = &raw
				manager.configLoader = committedConfigurationCRDLoader{source: &crd.DynamicConfigCRD{AdminQoSConfiguration: next}}
				require.NoError(t, manager.updateConfig(context.Background()))
				published := manager.conf.GetDynamicConfiguration()
				require.NotNil(t, published.SystemReclaimedEvictionPolicy)
				require.Equal(t, raw, *published.SystemReclaimedEvictionPolicy)
				require.NotSame(t, &raw, published.SystemReclaimedEvictionPolicy)
				require.Equal(t, full, *published.SystemEvictionPolicy)
			}
			// The loader rebuilds from startup, not from the last dynamic snapshot.
			manager.configLoader = committedConfigurationCRDLoader{source: &crd.DynamicConfigCRD{AdminQoSConfiguration: first}}
			require.NoError(t, manager.updateConfig(context.Background()))
			require.Equal(t, startup, manager.conf.GetDynamicConfiguration().SystemReclaimedEvictionPolicy)
			// Keep AQC metadata for the loader while removing the eviction section.
			empty := first.DeepCopy()
			empty.Spec.Config.EvictionConfig = nil
			manager.configLoader = committedConfigurationCRDLoader{source: &crd.DynamicConfigCRD{AdminQoSConfiguration: empty}}
			require.NoError(t, manager.updateConfig(context.Background()))
			require.Equal(t, startup, manager.conf.GetDynamicConfiguration().SystemReclaimedEvictionPolicy)
		})
	}
}

func stringPointerForPolicy(value string) *string { return &value }
