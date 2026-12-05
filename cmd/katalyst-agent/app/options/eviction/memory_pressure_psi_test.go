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

package eviction

import (
	"testing"

	"github.com/stretchr/testify/require"
	cliflag "k8s.io/component-base/cli/flag"

	"github.com/kubewharf/katalyst-core/pkg/config/agent/eviction"
)

func TestMemoryPSIWorkloadFlags(t *testing.T) {
	t.Parallel()
	options := NewMemoryPressureEvictionOptions()
	config := eviction.NewMemoryPressureEvictionPluginConfiguration()
	require.NoError(t, options.ApplyTo(config))
	require.Equal(t, []string{"/sys/fs/cgroup/kubepods/burstable"}, config.WorkloadPaths)
	sets := &cliflag.NamedFlagSets{}
	options.AddFlags(sets)
	require.Nil(t, sets.FlagSet("memory-pressure-eviction").Lookup("workload-path"))
	require.NoError(t, sets.FlagSet("memory-pressure-eviction").Parse([]string{"--workload-paths=/cgroup/b,/cgroup/a/,/cgroup/a"}))
	require.NoError(t, options.ApplyTo(config))
	require.Equal(t, []string{"/cgroup/a", "/cgroup/b"}, config.WorkloadPaths)
	// Only the resulting Configuration is normalized; Options remain input.
	require.Equal(t, []string{"/cgroup/b", "/cgroup/a/", "/cgroup/a"}, options.WorkloadPaths)
	// An empty root list would silently disable PSI instead of failing loudly.
	options.WorkloadPaths = nil
	require.Error(t, options.ApplyTo(config))
}

func TestSystemPressureWholePodRankingFlag(t *testing.T) {
	t.Parallel()
	options := NewMemoryPressureEvictionOptions()
	sets := &cliflag.NamedFlagSets{}
	options.AddFlags(sets)
	fs := sets.FlagSet("memory-pressure-eviction")
	flag := fs.Lookup("eviction-system-pressure-use-whole-pod-ranking")
	require.NotNil(t, flag)
	require.Equal(t, "false", flag.DefValue)
	config := eviction.NewMemoryPressureEvictionPluginConfiguration()
	require.NoError(t, options.ApplyTo(config))
	require.False(t, config.SystemPressureUseWholePodRanking)
	for _, enabled := range []string{"true", "false"} {
		require.NoError(t, fs.Parse([]string{"--eviction-system-pressure-use-whole-pod-ranking=" + enabled}))
		require.NoError(t, options.ApplyTo(config))
		require.Equal(t, enabled == "true", config.SystemPressureUseWholePodRanking)
	}
}

func TestMemoryPSIWorkloadPathsApplyTo(t *testing.T) {
	t.Parallel()
	for _, paths := range [][]string{{"/cgroup/a", "/cgroup/a/child"}, {"relative"}, {""}, {"/cgroup/a/../b"}, {"/", "/cgroup"}} {
		options := NewMemoryPressureEvictionOptions()
		options.WorkloadPaths = paths
		config := eviction.NewMemoryPressureEvictionPluginConfiguration()
		config.WorkloadPaths = []string{"/unchanged"}
		require.Error(t, options.ApplyTo(config))
		require.Equal(t, []string{"/unchanged"}, config.WorkloadPaths)
	}
	options := NewMemoryPressureEvictionOptions()
	options.WorkloadPaths = []string{" /cgroup/a ", "/cgroup/ab"}
	config := eviction.NewMemoryPressureEvictionPluginConfiguration()
	require.NoError(t, options.ApplyTo(config))
	require.Equal(t, []string{"/cgroup/a", "/cgroup/ab"}, config.WorkloadPaths)
}
