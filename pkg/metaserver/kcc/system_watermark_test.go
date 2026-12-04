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

	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic/crd"
)

func TestSystemWatermarkFactorPublication(t *testing.T) {
	t.Parallel()
	first := generateTestEvictionConfiguration(map[v1.ResourceName]float64{v1.ResourceCPU: 1.2})
	manager := constructTestDynamicConfigManager(t, "test-node", t.TempDir(), first)
	manager.defaultConfig.SystemWatermarkReclaimedReclaimableFactor = 0.25
	manager.defaultConfig.SystemWatermarkFullReclaimableFactor = 0.5
	zero, full := 0.0, 0.75
	next := first.DeepCopy()
	m := next.Spec.Config.EvictionConfig.MemoryPressureEvictionConfig
	m.SystemWatermarkReclaimedReclaimableFactor, m.SystemWatermarkFullReclaimableFactor = &zero, &full
	manager.configLoader = committedConfigurationCRDLoader{source: &crd.DynamicConfigCRD{AdminQoSConfiguration: next}}
	require.NoError(t, manager.updateConfig(context.Background()))
	published := manager.conf.GetDynamicConfiguration()
	require.Zero(t, published.SystemWatermarkReclaimedReclaimableFactor)
	require.Equal(t, full, published.SystemWatermarkFullReclaimableFactor)
	bad := next.DeepCopy()
	value := 2.0
	bad.Spec.Config.EvictionConfig.MemoryPressureEvictionConfig.SystemWatermarkReclaimedReclaimableFactor = &value
	manager.configLoader = committedConfigurationCRDLoader{source: &crd.DynamicConfigCRD{AdminQoSConfiguration: bad}}
	kswapdThreshold := 17
	bad.Spec.Config.EvictionConfig.MemoryPressureEvictionConfig.SystemKswapdRateThreshold = &kswapdThreshold
	require.NoError(t, manager.updateConfig(context.Background()))
	published = manager.conf.GetDynamicConfiguration()
	require.Equal(t, value, published.SystemWatermarkReclaimedReclaimableFactor)
	require.Equal(t, full, published.SystemWatermarkFullReclaimableFactor)
	require.Equal(t, kswapdThreshold, published.SystemKswapdRateThreshold, "watermark factors must not block unrelated AQC values")
	for _, sectionRemoved := range []bool{false, true} {
		restored := first.DeepCopy()
		if sectionRemoved {
			restored.Spec.Config.EvictionConfig = nil
		}
		manager.configLoader = committedConfigurationCRDLoader{source: &crd.DynamicConfigCRD{AdminQoSConfiguration: restored}}
		require.NoError(t, manager.updateConfig(context.Background()))
		got := manager.conf.GetDynamicConfiguration()
		require.Equal(t, 0.25, got.SystemWatermarkReclaimedReclaimableFactor)
		require.Equal(t, 0.5, got.SystemWatermarkFullReclaimableFactor)
	}
	// KCC publishes single overrides as merged values; the detector owns validity.
	bad = first.DeepCopy()
	bad.Spec.Config.EvictionConfig.MemoryPressureEvictionConfig.SystemWatermarkReclaimedReclaimableFactor = &value
	manager.configLoader = committedConfigurationCRDLoader{source: &crd.DynamicConfigCRD{AdminQoSConfiguration: bad}}
	require.NoError(t, manager.updateConfig(context.Background()))
	require.Equal(t, value, manager.conf.GetDynamicConfiguration().SystemWatermarkReclaimedReclaimableFactor)
	require.Equal(t, 0.5, manager.conf.GetDynamicConfiguration().SystemWatermarkFullReclaimableFactor)
}
