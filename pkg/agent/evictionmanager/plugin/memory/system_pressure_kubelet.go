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
	"fmt"
	"math"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	evictionapi "k8s.io/kubernetes/pkg/kubelet/eviction/api"

	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	evictionconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic/adminqos/eviction"
	kubeletmetric "github.com/kubewharf/katalyst-core/pkg/metaserver/agent/metric/provisioner/kubelet"
	"github.com/kubewharf/katalyst-core/pkg/metrics"
	"github.com/kubewharf/katalyst-core/pkg/util/general"
)

type kubeletMemoryObservation struct {
	NodeStartTime, KubeletStartTime, PodCgroupStartTime, SampleTime time.Time
	Available, Capacity, Reserve, Threshold                         int64
	KubeletReserve                                                  int64
	ReserveSource, ThresholdSource                                  string
}

func (s *SystemPressureEvictionPlugin) kubeletMemoryObservation(conf *dynamic.Configuration, now time.Time) (*kubeletMemoryObservation, error) {
	var override *evictionapi.ThresholdValue
	if conf.SystemKubeletMemoryHardThresholdOverride != nil {
		value, ignored, err := evictionconfig.ParseKubeletMemoryHardThreshold(*conf.SystemKubeletMemoryHardThresholdOverride)
		if err != nil || ignored {
			return nil, err
		}
		override = &value
	}
	var targetReserve *int64
	if conf.SystemKubeletMemoryReserveOverride != nil {
		value, err := evictionconfig.KubeletMemoryReserveBytes(*conf.SystemKubeletMemoryReserveOverride)
		if err != nil {
			return nil, err
		}
		targetReserve = &value
	}
	raw := s.metaServer.MetricsFetcher.GetByStringIndex(kubeletmetric.MemoryPressureSnapshotKey)
	snapshot, ok := raw.(*kubeletmetric.MemoryPressureSnapshot)
	if !ok || snapshot == nil {
		return nil, fmt.Errorf("kubelet memory snapshot unavailable")
	}
	maxAge := time.Duration(syncTolerationTurns) * s.syncPeriod
	if snapshot.NodeStartTime.IsZero() || snapshot.NodeStartTime.After(snapshot.SampleTime) ||
		snapshot.KubeletStartTime.After(snapshot.SampleTime) || snapshot.PodCgroupStartTime.After(snapshot.SampleTime) ||
		snapshot.SampleTime.IsZero() || snapshot.SampleTime.Unix() == 0 || snapshot.SampleTime.After(now) || now.Sub(snapshot.SampleTime) > maxAge ||
		snapshot.AvailableBytes < 0 || snapshot.CapacityBytes <= 0 || snapshot.AvailableBytes > snapshot.CapacityBytes {
		return nil, fmt.Errorf("invalid or stale kubelet Pod-domain sample")
	}
	// Following kubelet needs no reserve translation. A missing verified
	// reserve only blocks custom budgets, not the actual Pod-domain signal.
	kubeletReserve := int64(-1)
	if snapshot.SystemReservedMemoryBytes != nil && *snapshot.SystemReservedMemoryBytes >= 0 {
		kubeletReserve = *snapshot.SystemReservedMemoryBytes
	}
	reserve, reserveSource := kubeletReserve, "kubelet"
	capacity, available := snapshot.CapacityBytes, snapshot.AvailableBytes
	if targetReserve != nil {
		if kubeletReserve < 0 {
			return nil, fmt.Errorf("kubelet system memory reservation unavailable")
		}
		reserve, reserveSource = *targetReserve, "custom"
		if kubeletReserve > math.MaxInt64-snapshot.CapacityBytes || reserve >= snapshot.CapacityBytes+kubeletReserve {
			return nil, fmt.Errorf("target system reservation leaves no valid Pod-domain capacity")
		}
		// The override is a byte budget, not a cgroup limit: do not page-align it.
		capacity += kubeletReserve - reserve
		// Negative target available means usage exceeds the target budget.
		available += kubeletReserve - reserve
	}
	thresholdSource := "kubelet"
	var thresholdValue evictionapi.ThresholdValue
	if override != nil {
		thresholdValue, thresholdSource = *override, "custom"
	} else {
		if snapshot.HardThreshold == nil {
			return nil, fmt.Errorf("kubelet memory hard threshold unavailable")
		}
		value, ignored, err := evictionconfig.ParseKubeletMemoryHardThreshold(*snapshot.HardThreshold)
		if err != nil || ignored {
			return nil, err
		}
		thresholdValue = value
	}
	threshold := evictionapi.GetThresholdQuantity(thresholdValue, resource.NewQuantity(capacity, resource.BinarySI)).Value()
	if threshold < 0 || threshold >= capacity {
		return nil, fmt.Errorf("memory hard threshold outside target Pod-domain capacity")
	}
	return &kubeletMemoryObservation{
		NodeStartTime: snapshot.NodeStartTime, KubeletStartTime: snapshot.KubeletStartTime,
		PodCgroupStartTime: snapshot.PodCgroupStartTime, SampleTime: snapshot.SampleTime,
		Available: available, Capacity: capacity, Reserve: reserve, Threshold: threshold,
		KubeletReserve: kubeletReserve, ReserveSource: reserveSource, ThresholdSource: thresholdSource,
	}, nil
}

// Validate the sampled decision without replacing it, advancing its generation,
// or emitting another sample. Called under the plugin lock by decision consumers.
func (s *SystemPressureEvictionPlugin) kubeletMemoryDecisionIsFresh(conf *dynamic.Configuration, now time.Time) bool {
	if s.kubeletDecision == nil {
		return false
	}
	current, err := s.kubeletMemoryObservation(conf, now)
	if err != nil || current == nil {
		return false
	}
	previous := *s.kubeletDecision
	if current.SampleTime.Before(previous.SampleTime) ||
		(current.Available < current.Threshold) != (previous.Available < previous.Threshold) {
		return false
	}
	// Normal refreshes retain pressure in the same budget and identity.
	previous.SampleTime, previous.Available = current.SampleTime, current.Available
	if current.ReserveSource == "kubelet" {
		// Following uses the actual Pod budget, not verified reserve metadata.
		previous.Reserve, previous.KubeletReserve = current.Reserve, current.KubeletReserve
	}
	return previous == *current
}

func (s *SystemPressureEvictionPlugin) detectKubeletMemoryPressure(conf *dynamic.Configuration) (systemPressureResult, error) {
	obs, err := s.kubeletMemoryObservation(conf, time.Now())
	s.kubeletDecision = obs
	state := "valid"
	if err != nil {
		state = "unavailable"
	} else if obs == nil {
		state = "disabled"
	}
	for _, candidate := range []string{"valid", "unavailable", "disabled"} {
		var value int64
		if state == candidate {
			value = 1
		}
		_ = s.emitter.StoreInt64("system_kubelet_memory_state", value, metrics.MetricTypeNameRaw, metrics.MetricTag{Key: "state", Val: candidate})
	}
	if err != nil || obs == nil {
		return systemPressureResult{}, err
	}
	for _, v := range []struct {
		name  string
		value int64
	}{
		{"available_bytes", obs.Available},
		{"capacity_bytes", obs.Capacity},
		{"effective_reserve_bytes", obs.Reserve},
		{"effective_threshold_bytes", obs.Threshold},
		{"available_minus_threshold_bytes", obs.Available - obs.Threshold},
	} {
		if v.name == "effective_reserve_bytes" && v.value < 0 {
			continue
		}
		_ = s.emitter.StoreInt64("system_kubelet_memory_raw", v.value, metrics.MetricTypeNameRaw,
			metrics.MetricTag{Key: "metric_name", Val: v.name}, metrics.MetricTag{Key: "reserve_source", Val: obs.ReserveSource},
			metrics.MetricTag{Key: "threshold_source", Val: obs.ThresholdSource})
	}
	general.Infof("kubelet Pod-domain memory reserveSource=%s thresholdSource=%s available=%d capacity=%d reserve=%d threshold=%d sampleTime=%s", obs.ReserveSource, obs.ThresholdSource, obs.Available, obs.Capacity, obs.Reserve, obs.Threshold, obs.SampleTime)
	hit := obs.Available < obs.Threshold
	return systemPressureResult{fullEviction: hit, reclaimedEviction: hit}, nil
}
