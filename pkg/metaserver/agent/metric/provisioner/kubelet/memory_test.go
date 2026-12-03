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

package kubelet

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	statsapi "k8s.io/kubelet/pkg/apis/stats/v1alpha1"

	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	"github.com/kubewharf/katalyst-core/pkg/config/agent/global"
	"github.com/kubewharf/katalyst-core/pkg/consts"
	"github.com/kubewharf/katalyst-core/pkg/metaserver/agent/kubeletconfig"
	"github.com/kubewharf/katalyst-core/pkg/metaserver/agent/pod"
	"github.com/kubewharf/katalyst-core/pkg/metrics"
	utilmetric "github.com/kubewharf/katalyst-core/pkg/util/metric"
	"github.com/kubewharf/katalyst-core/pkg/util/native"
)

func memorySummary() *statsapi.Summary {
	a, w, nodeAvailable, nodeWorking := uint64(4), uint64(96), uint64(14), uint64(96)
	return &statsapi.Summary{Node: statsapi.NodeStats{
		NodeName: "test-node", StartTime: metav1.NewTime(time.Now().Add(-time.Hour)),
		Memory:           &statsapi.MemoryStats{AvailableBytes: &nodeAvailable, WorkingSetBytes: &nodeWorking},
		SystemContainers: []statsapi.ContainerStats{{Name: "pods", Memory: &statsapi.MemoryStats{Time: metav1.NewTime(time.Now()), AvailableBytes: &a, WorkingSetBytes: &w}}},
	}}
}

type memoryMetadataFetcher struct {
	pod.PodFetcherStub
	kubeletconfig.KubeletConfigFetcher
}

type countingMemoryConfigFetcher struct {
	calls int
	err   error
	ctx   context.Context
}

func (f *countingMemoryConfigFetcher) GetKubeletConfig(ctx context.Context) (*native.KubeletConfiguration, error) {
	f.calls++
	f.ctx = ctx
	return &native.KubeletConfiguration{SystemReserved: map[string]string{"memory": "10"}, EvictionHard: map[string]string{"memory.available": "7"}, EnforceNodeAllocatable: []string{"pods"}}, f.err
}

func TestKubeletMemoryConfigRequirementAfterSummary(t *testing.T) {
	t.Parallel()
	for _, parentTimeout := range []time.Duration{0, time.Second} {
		parentTimeout := parentTimeout
		t.Run(parentTimeout.String(), func(t *testing.T) {
			t.Parallel()
			dc := dynamic.NewDynamicAgentConfiguration()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// The snapshot uses the configuration current after Summary returns.
				conf := dynamic.NewConfiguration()
				conf.EnableSystemLevelEviction = true
				policy := "kubelet-allocatable-memory"
				conf.SystemEvictionPolicy = &policy
				dc.SetDynamicConfiguration(conf)
				json.NewEncoder(w).Encode(memorySummary())
			}))
			defer server.Close()
			base := &global.BaseConfiguration{NodeName: "test-node", KubeletConfiguration: &global.KubeletConfiguration{
				KubeletReadOnlyPort: server.Listener.Addr().(*net.TCPAddr).Port, KubeletSummaryEndpoint: "stats/summary",
			}}
			f := &countingMemoryConfigFetcher{}
			store := utilmetric.NewMetricStore()
			p := NewKubeletSummaryProvisioner(base, nil, metrics.DummyMetrics{}, &memoryMetadataFetcher{KubeletConfigFetcher: f}, store, nil).(*KubeletSummaryProvisioner)
			p.SetDynamicConfiguration(dc)
			ctx := context.Background()
			if parentTimeout != 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, parentTimeout)
				defer cancel()
			}
			before := time.Now()
			p.Run(ctx)
			require.Equal(t, 1, f.calls)
			deadline, ok := f.ctx.Deadline()
			require.True(t, ok)
			if parentTimeout != 0 {
				parentDeadline, _ := ctx.Deadline()
				require.Equal(t, parentDeadline, deadline)
			} else {
				require.False(t, deadline.Before(before.Add(10*time.Second)))
				require.False(t, deadline.After(time.Now().Add(10*time.Second)))
			}
			require.ErrorIs(t, f.ctx.Err(), context.Canceled)
			snapshot := store.GetByStringIndex(MemoryPressureSnapshotKey).(*MemoryPressureSnapshot)
			require.Equal(t, int64(10), *snapshot.SystemReservedMemoryBytes)
		})
	}
}

func TestKubeletMemorySnapshotValidation(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		mutate func(*statsapi.Summary)
		valid  bool
	}{
		{"valid", func(*statsapi.Summary) {}, true},
		{"identity mismatch", func(s *statsapi.Summary) { s.Node.NodeName = "other" }, false},
		{"missing memory", func(s *statsapi.Summary) { s.Node.SystemContainers[0].Memory = nil }, false},
		{"missing available", func(s *statsapi.Summary) { s.Node.SystemContainers[0].Memory.AvailableBytes = nil }, false},
		{"missing working", func(s *statsapi.Summary) { s.Node.SystemContainers[0].Memory.WorkingSetBytes = nil }, false},
		{"duplicate pods", func(s *statsapi.Summary) {
			s.Node.SystemContainers = append(s.Node.SystemContainers, s.Node.SystemContainers[0])
		}, false},
		{"missing pods", func(s *statsapi.Summary) { s.Node.SystemContainers[0].Name = "kubelet" }, false},
		{"zero time", func(s *statsapi.Summary) { s.Node.SystemContainers[0].Memory.Time = metav1.Time{} }, false},
		{"overflow", func(s *statsapi.Summary) { *s.Node.SystemContainers[0].Memory.AvailableBytes = math.MaxInt64 }, false},
		{"zero available", func(s *statsapi.Summary) { *s.Node.SystemContainers[0].Memory.AvailableBytes = 0 }, true},
	} {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			input := memorySummary()
			tt.mutate(input)
			s, err := newMemoryPressureSnapshot(input, "test-node")
			require.Equal(t, tt.valid, err == nil)
			require.Equal(t, tt.valid, s != nil)
		})
	}
	for _, tt := range []struct {
		reserve, hard string
		valid         bool
	}{
		{"10", "5", true},
		{"10", "10%", true},
		{"10", "0%", true},
		{"10", "100%", true},
		{"10", "0", false},
		{"10", "NaN%", false},
		{"10", "bad", false},
		{"-1", "5", false},
		{"11", "5", false},
		{"9223372036854775808", "5", false},
	} {
		tt := tt
		t.Run(tt.reserve+tt.hard, func(t *testing.T) {
			t.Parallel()
			input := memorySummary()
			s, err := newMemoryPressureSnapshot(input, "test-node")
			require.NoError(t, err)
			err = s.applyKubeletConfig(&native.KubeletConfiguration{SystemReserved: map[string]string{"memory": tt.reserve}, EvictionHard: map[string]string{"memory.available": tt.hard}, EnforceNodeAllocatable: []string{"pods"}}, nil, input.Node.Memory)
			require.Equal(t, tt.valid, err == nil)
		})
	}
	input := memorySummary()
	s, err := newMemoryPressureSnapshot(input, "test-node")
	require.NoError(t, err)
	require.Error(t, s.applyKubeletConfig(&native.KubeletConfiguration{}, nil, input.Node.Memory))
	require.Nil(t, s.SystemReservedMemoryBytes)
	// Missing reservation is valid zero, not config unavailable.
	*input.Node.Memory.AvailableBytes = 4
	require.NoError(t, s.applyKubeletConfig(&native.KubeletConfiguration{EvictionHard: map[string]string{"memory.available": "5"}, EnforceNodeAllocatable: []string{"pods"}}, nil, input.Node.Memory))
	require.NotNil(t, s.SystemReservedMemoryBytes)
	require.Zero(t, *s.SystemReservedMemoryBytes)
}

func TestKubeletMemoryPageRoundedBudget(t *testing.T) {
	t.Parallel()
	pageSize := uint64(os.Getpagesize())
	nodeCapacity := uint64(16 * 1024 * 1024 * 1024)
	budget := nodeCapacity - 1000000000
	for _, capacity := range []uint64{budget - budget%pageSize, budget + pageSize - budget%pageSize} {
		capacity := capacity
		t.Run(fmt.Sprint(capacity), func(t *testing.T) {
			t.Parallel()
			input := memorySummary()
			*input.Node.Memory.AvailableBytes = nodeCapacity - 1024*1024*1024
			*input.Node.Memory.WorkingSetBytes = 1024 * 1024 * 1024
			*input.Node.SystemContainers[0].Memory.AvailableBytes = 10 * 1024 * 1024
			*input.Node.SystemContainers[0].Memory.WorkingSetBytes = capacity - 10*1024*1024
			s, err := newMemoryPressureSnapshot(input, "test-node")
			require.NoError(t, err)
			require.NoError(t, s.applyKubeletConfig(&native.KubeletConfiguration{SystemReserved: map[string]string{"memory": "1G"}, EvictionHard: map[string]string{"memory.available": "100Mi"}, EnforceNodeAllocatable: []string{"pods"}}, nil, input.Node.Memory))
			require.NotNil(t, s.SystemReservedMemoryBytes)
		})
	}
}

func TestKubeletMemoryReusesMetadataConfigFetcher(t *testing.T) {
	t.Parallel()
	configRequests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stats/summary" {
			json.NewEncoder(w).Encode(memorySummary())
			return
		}
		configRequests++
		http.Error(w, "must reuse metadata", 500)
	}))
	defer server.Close()
	base := &global.BaseConfiguration{NodeName: "test-node", KubeletConfiguration: &global.KubeletConfiguration{KubeletReadOnlyPort: server.Listener.Addr().(*net.TCPAddr).Port, KubeletSummaryEndpoint: "stats/summary", KubeletConfigEndpoint: "configz"}}
	f := &countingMemoryConfigFetcher{}
	metadata := &memoryMetadataFetcher{KubeletConfigFetcher: f}
	store := utilmetric.NewMetricStore()
	p := NewKubeletSummaryProvisioner(base, nil, metrics.DummyMetrics{}, metadata, store, nil).(*KubeletSummaryProvisioner)
	require.Same(t, metadata, p.configFetcher)
	dc := dynamic.NewDynamicAgentConfiguration()
	conf := dc.GetDynamicConfiguration()
	conf.EnableSystemLevelEviction = true
	policy := "kubelet-allocatable-memory"
	conf.SystemEvictionPolicy = &policy
	p.SetDynamicConfiguration(dc)
	p.Run(context.Background())
	s := store.GetByStringIndex(MemoryPressureSnapshotKey).(*MemoryPressureSnapshot)
	require.Equal(t, int64(10), *s.SystemReservedMemoryBytes)
	require.Equal(t, "7", *s.HardThreshold)
	require.Equal(t, 1, f.calls)
	replacement := &countingMemoryConfigFetcher{}
	metadata.KubeletConfigFetcher = replacement
	p.Run(context.Background())
	require.Equal(t, 1, replacement.calls)
	require.Equal(t, 1, f.calls)
	replacement.err = fmt.Errorf("owner unavailable")
	p.Run(context.Background())
	s = store.GetByStringIndex(MemoryPressureSnapshotKey).(*MemoryPressureSnapshot)
	require.Equal(t, int64(4), s.AvailableBytes)
	require.Nil(t, s.SystemReservedMemoryBytes)
	require.Nil(t, s.HardThreshold)
	require.Zero(t, configRequests)
}

func TestKubeletMemoryConfigzPolicyAndReserveDemand(t *testing.T) {
	t.Parallel()
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stats/summary" {
			json.NewEncoder(w).Encode(memorySummary())
			return
		}
		calls++
		fmt.Fprint(w, `{"kubeletconfig":{"systemReserved":{"memory":"10"},"evictionHard":{"memory.available":"5"},"enforceNodeAllocatable":["pods"]}}`)
	}))
	defer server.Close()
	base := &global.BaseConfiguration{NodeName: "test-node", KubeletConfiguration: &global.KubeletConfiguration{KubeletReadOnlyPort: server.Listener.Addr().(*net.TCPAddr).Port, KubeletSummaryEndpoint: "stats/summary", KubeletConfigEndpoint: "configz"}}
	store := utilmetric.NewMetricStore()
	p := NewKubeletSummaryProvisioner(base, nil, metrics.DummyMetrics{}, &memoryMetadataFetcher{KubeletConfigFetcher: kubeletconfig.NewKubeletConfigFetcher(base, metrics.DummyMetrics{})}, store, nil).(*KubeletSummaryProvisioner)
	dc := dynamic.NewDynamicAgentConfiguration()
	p.SetDynamicConfiguration(dc)
	for _, tt := range []struct {
		name, full, reclaimed, reserve, hard string
		enabled, want                        bool
	}{
		{name: "defaults", enabled: true},
		{name: "follow", full: "kubelet-allocatable-memory", enabled: true, want: true},
		{name: "custom budget", full: "kubelet-allocatable-memory", reserve: "20", enabled: true, want: true},
		{name: "zero budget", full: "kubelet-allocatable-memory", reserve: "0", enabled: true, want: true},
		{name: "both custom", full: "kubelet-allocatable-memory", reserve: "20", hard: "5%", enabled: true, want: true},
		{name: "ignored hard", full: "kubelet-allocatable-memory", hard: "0%", enabled: true},
		{name: "invalid hard", full: "kubelet-allocatable-memory", hard: "0Gi", enabled: true},
		{name: "negative budget", full: "kubelet-allocatable-memory", reserve: "-1", enabled: true},
		{name: "system off", full: "kubelet-allocatable-memory"},
		{name: "invalid full valid reclaimed", full: "invalid", reclaimed: "kubelet-allocatable-memory", enabled: true, want: true},
		{name: "both", full: "kubelet-allocatable-memory", reclaimed: "kubelet-allocatable-memory", enabled: true, want: true},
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
			before := calls
			p.Run(context.Background())
			s := store.GetByStringIndex(MemoryPressureSnapshotKey).(*MemoryPressureSnapshot)
			require.Equal(t, int64(4), s.AvailableBytes)
			if tt.want {
				require.Equal(t, before+1, calls)
				require.Equal(t, int64(10), *s.SystemReservedMemoryBytes)
				require.Equal(t, "5", *s.HardThreshold)
			} else {
				require.Equal(t, before, calls)
				require.Nil(t, s.SystemReservedMemoryBytes)
				require.Nil(t, s.HardThreshold)
			}
		}
	}
}

func TestKubeletMemoryMissingConfigFetcher(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/stats/summary", r.URL.Path)
		json.NewEncoder(w).Encode(memorySummary())
	}))
	defer server.Close()
	base := &global.BaseConfiguration{NodeName: "test-node", KubeletConfiguration: &global.KubeletConfiguration{KubeletReadOnlyPort: server.Listener.Addr().(*net.TCPAddr).Port, KubeletSummaryEndpoint: "stats/summary"}}
	for _, metadata := range []pod.PodFetcher{nil, &pod.PodFetcherStub{}} {
		store := utilmetric.NewMetricStore()
		p := NewKubeletSummaryProvisioner(base, nil, metrics.DummyMetrics{}, metadata, store, nil).(*KubeletSummaryProvisioner)
		dc := dynamic.NewDynamicAgentConfiguration()
		c := dc.GetDynamicConfiguration()
		policy := "kubelet-allocatable-memory"
		c.SystemEvictionPolicy = &policy
		q := resource.MustParse("10")
		c.SystemKubeletMemoryReserveOverride = &q
		p.SetDynamicConfiguration(dc)
		p.Run(context.Background())
		s := store.GetByStringIndex(MemoryPressureSnapshotKey).(*MemoryPressureSnapshot)
		require.Equal(t, int64(4), s.AvailableBytes)
		require.Nil(t, s.SystemReservedMemoryBytes)
	}
}

func TestKubeletMemoryCollectionCancellation(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(entered); <-r.Context().Done() }))
	defer server.Close()
	base := &global.BaseConfiguration{NodeName: "test-node", KubeletConfiguration: &global.KubeletConfiguration{KubeletReadOnlyPort: server.Listener.Addr().(*net.TCPAddr).Port, KubeletSummaryEndpoint: "stats/summary"}}
	store := utilmetric.NewMetricStore()
	last := &MemoryPressureSnapshot{SampleTime: time.Now(), AvailableBytes: 4}
	store.SetByStringIndex(MemoryPressureSnapshotKey, last)
	p := NewKubeletSummaryProvisioner(base, nil, metrics.DummyMetrics{}, nil, store, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	<-entered
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ignored cancellation")
	}
	require.Equal(t, last, store.GetByStringIndex(MemoryPressureSnapshotKey))
}

func TestKubeletMemoryProvisionerHTTPAndFailure(t *testing.T) {
	t.Parallel()
	input := memorySummary()
	var calls int
	failConfig, failSummary := false, false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stats/summary" {
			if failSummary {
				http.Error(w, "failed", 500)
				return
			}
			json.NewEncoder(w).Encode(input)
			return
		}
		calls++
		if failConfig {
			http.Error(w, "denied", 403)
			return
		}
		fmt.Fprint(w, `{"kubeletconfig":{"systemReserved":{"memory":"10"},"evictionHard":{"memory.available":"5"},"enforceNodeAllocatable":["pods"]}}`)
	}))
	defer server.Close()
	base := &global.BaseConfiguration{NodeName: "test-node", KubeletConfiguration: &global.KubeletConfiguration{KubeletReadOnlyPort: server.Listener.Addr().(*net.TCPAddr).Port, KubeletSummaryEndpoint: "stats/summary", KubeletConfigEndpoint: "configz"}}
	store := utilmetric.NewMetricStore()
	p := NewKubeletSummaryProvisioner(base, nil, metrics.DummyMetrics{}, &memoryMetadataFetcher{KubeletConfigFetcher: kubeletconfig.NewKubeletConfigFetcher(base, metrics.DummyMetrics{})}, store, nil).(*KubeletSummaryProvisioner)
	dc := dynamic.NewDynamicAgentConfiguration()
	policy := "kubelet-allocatable-memory"
	dc.GetDynamicConfiguration().EnableSystemLevelEviction = true
	dc.GetDynamicConfiguration().SystemEvictionPolicy = &policy
	p.SetDynamicConfiguration(dc)
	p.Run(context.Background())
	s := store.GetByStringIndex(MemoryPressureSnapshotKey).(*MemoryPressureSnapshot)
	require.Equal(t, int64(10), *s.SystemReservedMemoryBytes)
	require.Equal(t, "5", *s.HardThreshold)
	*s.SystemReservedMemoryBytes = 99
	*s.HardThreshold = "99"
	s.AvailableBytes = 99
	s = store.GetByStringIndex(MemoryPressureSnapshotKey).(*MemoryPressureSnapshot)
	require.Equal(t, int64(10), *s.SystemReservedMemoryBytes)
	require.Equal(t, "5", *s.HardThreshold)
	require.Equal(t, int64(4), s.AvailableBytes)
	failConfig = true
	input.Node.SystemContainers[0].Memory.Time = metav1.NewTime(input.Node.SystemContainers[0].Memory.Time.Add(time.Second))
	p.Run(context.Background())
	s = store.GetByStringIndex(MemoryPressureSnapshotKey).(*MemoryPressureSnapshot)
	require.Equal(t, input.Node.SystemContainers[0].Memory.Time.Unix(), s.SampleTime.Unix())
	require.Nil(t, s.SystemReservedMemoryBytes)
	require.Nil(t, s.HardThreshold)
	// Invalid memory must not suppress the existing FS collection path.
	fsAvailable := uint64(42)
	input.Node.Fs = &statsapi.FsStats{Time: metav1.Now(), AvailableBytes: &fsAvailable}
	input.Node.SystemContainers[0].Memory = nil
	p.Run(context.Background())
	raw := store.GetByStringIndex(MemoryPressureSnapshotKey)
	require.Equal(t, s, raw)
	fs, err := store.GetNodeMetric(consts.MetricsNodeFsAvailable)
	require.NoError(t, err)
	require.Equal(t, float64(42), fs.Value)
	require.Equal(t, 2, calls)
	failSummary = true
	p.Run(context.Background())
	require.Equal(t, s, store.GetByStringIndex(MemoryPressureSnapshotKey))
	require.Equal(t, 2, calls)
	// Without a successful sample, failures leave the snapshot unavailable.
	emptyStore := utilmetric.NewMetricStore()
	p.metricStore = emptyStore
	p.Run(context.Background())
	require.Nil(t, emptyStore.GetByStringIndex(MemoryPressureSnapshotKey))
	failSummary = false
	p.Run(context.Background())
	require.Nil(t, emptyStore.GetByStringIndex(MemoryPressureSnapshotKey))
}
