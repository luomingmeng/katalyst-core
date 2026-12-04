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
	"fmt"
	"math"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	statsapi "k8s.io/kubelet/pkg/apis/stats/v1alpha1"

	evictionconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic/adminqos/eviction"
	"github.com/kubewharf/katalyst-core/pkg/metrics"
	"github.com/kubewharf/katalyst-core/pkg/util/general"
	"github.com/kubewharf/katalyst-core/pkg/util/native"
)

const MemoryPressureSnapshotKey = "kubelet.memory.pressure.snapshot"

// MemoryPressureSnapshot holds the last valid memory sample; consumers bound its age by SampleTime.
// Nil metadata means it was not needed or could not be validated; consumers require
// only the fields used by their current mode. A pointer preserves valid zero reserve.
// Publish once; error details stay at the collection boundary.
type MemoryPressureSnapshot struct {
	NodeStartTime             time.Time
	KubeletStartTime          time.Time
	PodCgroupStartTime        time.Time
	SampleTime                time.Time
	AvailableBytes            int64
	CapacityBytes             int64
	SystemReservedMemoryBytes *int64
	HardThreshold             *string
}

func (p *KubeletSummaryProvisioner) processMemoryPressureSnapshot(ctx context.Context, summary *statsapi.Summary) {
	snapshot, sampleErr := newMemoryPressureSnapshot(summary, p.nodeName)
	var configError int64
	if sampleErr != nil {
		general.Warningf("invalid kubelet Pod-domain memory: %v", sampleErr)
	}
	conf := p.dynamicConfig.GetDynamicConfiguration()
	if sampleErr == nil && conf != nil && conf.KubeletConfigRequiredForMemorySnapshot() {
		var configErr error
		if p.configFetcher == nil {
			configErr = fmt.Errorf("metadata kubelet config fetcher unavailable")
		} else {
			// Bound config I/O independently of the preceding Summary request.
			configCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			config, err := p.configFetcher.GetKubeletConfig(configCtx)
			configErr = err
			if configErr == nil {
				configErr = snapshot.applyKubeletConfig(config, summary.Node.Memory,
					conf.SystemKubeletMemoryReserveOverride != nil, conf.SystemKubeletMemoryHardThresholdOverride == nil)
			}
		}
		if configErr != nil {
			configError = 1
			general.Warningf("kubelet memory configuration unavailable: %v", configErr)
		}
	}
	_ = p.emitter.StoreInt64("kubelet_memory_config_error", configError, metrics.MetricTypeNameRaw)
	if snapshot != nil {
		p.metricStore.SetByStringIndex(MemoryPressureSnapshotKey, snapshot)
	}
}

func newMemoryPressureSnapshot(summary *statsapi.Summary, expectedNode string) (*MemoryPressureSnapshot, error) {
	if summary == nil || summary.Node.NodeName == "" || (expectedNode != "" && summary.Node.NodeName != expectedNode) || summary.Node.StartTime.IsZero() {
		return nil, fmt.Errorf("invalid kubelet node identity")
	}
	s := &MemoryPressureSnapshot{NodeStartTime: summary.Node.StartTime.Time}
	count := 0
	for _, c := range summary.Node.SystemContainers {
		if c.Name == "kubelet" {
			s.KubeletStartTime = c.StartTime.Time
		}
		if c.Name != "pods" {
			continue
		}
		count++
		s.PodCgroupStartTime = c.StartTime.Time
		m := c.Memory
		if m == nil || m.AvailableBytes == nil || m.WorkingSetBytes == nil || m.Time.IsZero() {
			return nil, fmt.Errorf("missing Pod-domain memory")
		}
		a, w := *m.AvailableBytes, *m.WorkingSetBytes
		if a > math.MaxInt64 || w > math.MaxInt64-a || a+w == 0 {
			return nil, fmt.Errorf("invalid Pod-domain capacity")
		}
		s.AvailableBytes, s.CapacityBytes, s.SampleTime = int64(a), int64(a+w), m.Time.Time
	}
	if count != 1 {
		return nil, fmt.Errorf("missing or duplicate pods system container")
	}
	return s, nil
}

func (s *MemoryPressureSnapshot) applyKubeletConfig(c *native.KubeletConfiguration,
	nodeMemory *statsapi.MemoryStats, needReserve, needThreshold bool,
) error {
	if c == nil {
		return fmt.Errorf("kubelet configuration unavailable")
	}
	// Validate only the metadata consumed by the current detection mode.
	var thresholdErr error
	if needThreshold {
		if raw, ok := c.EvictionHard["memory.available"]; ok {
			s.HardThreshold = &raw
			_, _, thresholdErr = evictionconfig.ParseKubeletMemoryHardThreshold(raw)
		} else {
			thresholdErr = fmt.Errorf("kubelet memory hard threshold missing")
		}
	}
	if !needReserve {
		return thresholdErr
	}
	var systemReserved, kubeReserved int64
	for _, v := range []struct {
		raw map[string]string
		out *int64
	}{{c.SystemReserved, &systemReserved}, {c.KubeReserved, &kubeReserved}} {
		if raw, ok := v.raw["memory"]; ok {
			q, err := resource.ParseQuantity(raw)
			if err != nil {
				return fmt.Errorf("invalid kubelet memory reservation: %w", err)
			}
			bytes, err := evictionconfig.KubeletMemoryReserveBytes(q)
			if err != nil {
				return err
			}
			*v.out = bytes
		}
	}
	if nodeMemory == nil || nodeMemory.AvailableBytes == nil || nodeMemory.WorkingSetBytes == nil {
		return fmt.Errorf("node memory capacity unavailable")
	}
	a, w := *nodeMemory.AvailableBytes, *nodeMemory.WorkingSetBytes
	if a > math.MaxInt64 || w > math.MaxInt64-a || a+w == 0 {
		return fmt.Errorf("invalid node memory capacity")
	}
	capacity := int64(a + w)
	if systemReserved >= capacity || kubeReserved >= capacity-systemReserved {
		return fmt.Errorf("kubelet reservation leaves no Pod-domain capacity")
	}
	// Validate the actual Pod capacity before translating a custom reserve.
	// An enforcement declaration alone does not prove that the limit converged.
	budget := capacity - systemReserved - kubeReserved
	pageSize := int64(os.Getpagesize())
	// Accept the exact budget or its adjacent page-aligned limits; no wider drift.
	roundedDown := budget - budget%pageSize
	roundedUp := roundedDown
	if budget%pageSize != 0 && roundedDown <= math.MaxInt64-pageSize {
		roundedUp += pageSize
	}
	if s.CapacityBytes != budget && s.CapacityBytes != roundedDown && s.CapacityBytes != roundedUp {
		return fmt.Errorf("kubelet configuration does not match actual Pod-domain capacity")
	}
	s.SystemReservedMemoryBytes = &systemReserved
	return thresholdErr
}
