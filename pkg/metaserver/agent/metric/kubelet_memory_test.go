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

package metric

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	statsapi "k8s.io/kubelet/pkg/apis/stats/v1alpha1"

	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	"github.com/kubewharf/katalyst-core/pkg/config/agent/global"
	metaconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/metaserver"
	"github.com/kubewharf/katalyst-core/pkg/metaserver/agent/kubeletconfig"
	kubeletmetric "github.com/kubewharf/katalyst-core/pkg/metaserver/agent/metric/provisioner/kubelet"
	"github.com/kubewharf/katalyst-core/pkg/metaserver/agent/pod"
	"github.com/kubewharf/katalyst-core/pkg/metrics"
)

type kubeletMemoryMetadataFetcher struct {
	pod.PodFetcherStub
	kubeletconfig.KubeletConfigFetcher
}

func TestKubeletMemoryDynamicCollectionWiring(t *testing.T) {
	t.Parallel()
	var summaryCalls, configCalls int
	available, working, nodeAvailable := uint64(4), uint64(96), uint64(14)
	summary := &statsapi.Summary{Node: statsapi.NodeStats{NodeName: "test-node", StartTime: metav1.NewTime(time.Now().Add(-time.Hour)), Memory: &statsapi.MemoryStats{AvailableBytes: &nodeAvailable, WorkingSetBytes: &working}, SystemContainers: []statsapi.ContainerStats{{Name: "pods", Memory: &statsapi.MemoryStats{Time: metav1.Now(), AvailableBytes: &available, WorkingSetBytes: &working}}}}}
	failConfig := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stats/summary" {
			summaryCalls++
			json.NewEncoder(w).Encode(summary)
			return
		}
		configCalls++
		if failConfig {
			http.Error(w, "denied", 403)
			return
		}
		fmt.Fprint(w, `{"kubeletconfig":{"systemReserved":{"memory":"10"},"evictionHard":{"memory.available":"5"},"enforceNodeAllocatable":["pods"]}}`)
	}))
	defer server.Close()
	base := &global.BaseConfiguration{NodeName: "test-node", KubeletConfiguration: &global.KubeletConfiguration{KubeletReadOnlyPort: server.Listener.Addr().(*net.TCPAddr).Port, KubeletSummaryEndpoint: "stats/summary", KubeletConfigEndpoint: "configz"}}
	config := &metaconfig.MetricConfiguration{MetricProvisions: []string{metaconfig.MetricProvisionerKubelet}, DefaultInterval: time.Hour}
	dc := dynamic.NewDynamicAgentConfiguration()
	metadata := &kubeletMemoryMetadataFetcher{KubeletConfigFetcher: kubeletconfig.NewKubeletConfigFetcher(base, metrics.DummyMetrics{})}
	fetcher := NewMetricsFetcher(base, config, metrics.DummyMetrics{}, metadata, nil, dc).(*MetricsFetcherImpl)
	for _, tt := range []struct {
		name, full, reclaimed, reserve, hard string
		enabled, wantConfig                  bool
	}{
		{name: "defaults", enabled: true},
		{name: "full follow", full: "kubelet-allocatable-memory", enabled: true, wantConfig: true},
		{name: "custom", full: "kubelet-allocatable-memory", reserve: "20", hard: "10%", enabled: true, wantConfig: true},
		{name: "zero reserve", full: "kubelet-allocatable-memory", reserve: "0", enabled: true, wantConfig: true},
		{name: "ignored threshold", full: "kubelet-allocatable-memory", hard: "0%", enabled: true},
		{name: "reclaimed follow", full: "disabled", reclaimed: "kubelet-allocatable-memory", enabled: true, wantConfig: true},
		{name: "system off", full: "kubelet-allocatable-memory"},
		{name: "config failure", full: "kubelet-allocatable-memory", enabled: true, wantConfig: true},
		{name: "custom fails without config", full: "kubelet-allocatable-memory", reserve: "20", hard: "5", enabled: true, wantConfig: true},
	} {
		{
			c := dynamic.NewConfiguration()
			c.EnableSystemLevelEviction = tt.enabled
			if tt.full != "" {
				c.SystemEvictionPolicy = &tt.full
			}
			if tt.reclaimed != "" {
				c.SystemReclaimedEvictionPolicy = &tt.reclaimed
			}
			if tt.reserve != "" {
				q := resource.MustParse(tt.reserve)
				c.SystemKubeletMemoryReserveOverride = &q
			}
			if tt.hard != "" {
				c.SystemKubeletMemoryHardThresholdOverride = &tt.hard
			}
			dc.SetDynamicConfiguration(c)
			failConfig = tt.name == "config failure" || tt.name == "custom fails without config"
			before := configCalls
			fetcher.init(context.Background())
			s := fetcher.GetByStringIndex(kubeletmetric.MemoryPressureSnapshotKey).(*kubeletmetric.MemoryPressureSnapshot)
			require.Equal(t, int64(4), s.AvailableBytes)
			if tt.wantConfig {
				require.Equal(t, before+1, configCalls)
			} else {
				require.Equal(t, before, configCalls)
			}
			if tt.wantConfig && !failConfig {
				require.Equal(t, int64(10), *s.SystemReservedMemoryBytes)
				require.Equal(t, "5", *s.HardThreshold)
			} else {
				require.Nil(t, s.SystemReservedMemoryBytes)
				require.Nil(t, s.HardThreshold)
			}
		}
	}
	require.Equal(t, 9, summaryCalls)
	old := NewMetricsFetcher(base, config, metrics.DummyMetrics{}, nil, nil).(*MetricsFetcherImpl)
	before := configCalls
	old.init(context.Background())
	require.Equal(t, before, configCalls)
	s := old.GetByStringIndex(kubeletmetric.MemoryPressureSnapshotKey).(*kubeletmetric.MemoryPressureSnapshot)
	require.Equal(t, int64(4), s.AvailableBytes)
	require.Nil(t, s.SystemReservedMemoryBytes)
}
