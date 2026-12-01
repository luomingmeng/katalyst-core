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
	"time"

	"github.com/kubewharf/katalyst-core/pkg/metrics"
	"github.com/kubewharf/katalyst-core/pkg/util/machine"
)

const (
	metricsNameNumaGateRatio      = "numa_safe_available_gate_ratio"
	metricsNameNumaGateSuppressed = "numa_safe_available_gate_suppressed"

	metricsTagKeyNumaGateState = "gate_state"

	metricsTagValueNumaGateOpen     = "open"
	metricsTagValueNumaGateClosed   = "closed"
	metricsTagValueNumaGateDisabled = "disabled"
)

// numaZoneSample is one immutable read of a NUMA node's Normal zone. Values are
// in pages, matching /proc/zoneinfo.
type numaZoneSample struct {
	Free            uint64
	Min             uint64
	Low             uint64
	FileInactive    uint64
	SlabReclaimable uint64
}

// safeAvailable is the memory expected to be available without evicting hot
// memory: free pages plus reclaimable page cache and reclaimable slab. It is an
// estimate, not an OOM guarantee, because reclaim may still require writeback.
func (s numaZoneSample) safeAvailable() uint64 {
	return s.Free + s.FileInactive + s.SlabReclaimable
}

// numaZoneSnapshot is published by the sampler and never mutated afterwards.
type numaZoneSnapshot struct {
	sampledAt time.Time
	ok        bool
	samples   map[int]numaZoneSample
}

// numaGateEntry is the per-NUMA input of the cross-NUMA gate.
type numaGateEntry struct {
	NumaID int
	// Safe is the safe available amount of the NUMA node.
	Safe uint64
	// LowBound is the low watermark used as the node level bound.
	LowBound uint64
}

// numaGateDecision is the outcome of the cross-NUMA gate.
type numaGateDecision struct {
	// Open means the aggregate condition holds and reclaim is allowed.
	Open bool
	// NodeBelow reports that at least one NUMA node is below its own low bound.
	NodeBelow bool
	// Ratio is sum(safe) / sum(lowBound), for observability only.
	Ratio float64
}

// evaluateNumaSafeAvailableGate implements the cross-NUMA rule: reclaim is
// allowed only when at least one NUMA node is below its own low bound AND the
// sum of safe available memory across all NUMA nodes is below
// scaleFactor * sum(low bounds). While the aggregate still has headroom, a
// single imbalanced NUMA node must not trigger reclaim by itself.
func evaluateNumaSafeAvailableGate(entries []numaGateEntry, scaleFactor float64) numaGateDecision {
	var safeSum, lowSum uint64
	nodeBelow := false
	for _, e := range entries {
		safeSum += e.Safe
		lowSum += e.LowBound
		if e.Safe < e.LowBound {
			nodeBelow = true
		}
	}

	if lowSum == 0 {
		return numaGateDecision{}
	}

	return numaGateDecision{
		Open:      nodeBelow && float64(safeSum) < scaleFactor*float64(lowSum),
		NodeBelow: nodeBelow,
		Ratio:     float64(safeSum) / float64(lowSum),
	}
}

// sampleNumaZoneInfo reads /proc/zoneinfo once and publishes a new snapshot.
// Only the sampler performs this I/O in steady state; the decision path reuses
// the published snapshot so a burst can be observed between two sync rounds.
func (n *NumaMemoryPressurePlugin) sampleNumaZoneInfo() {
	infos := machine.GetNormalZoneInfo(hostZoneInfoFile)
	byNode := machine.IndexNormalZoneInfoByNode(infos)

	samples := make(map[int]numaZoneSample, len(byNode))
	for numaID, info := range byNode {
		samples[numaID] = numaZoneSample{
			Free:            info.Free,
			Min:             info.Min,
			Low:             info.Low,
			FileInactive:    info.FileInactive,
			SlabReclaimable: info.SlabReclaimable,
		}
	}

	n.snapshotMutex.Lock()
	n.snapshot = &numaZoneSnapshot{sampledAt: time.Now(), ok: len(samples) > 0, samples: samples}
	n.snapshotMutex.Unlock()
}

// currentNumaSamples returns the newest samples, sampling synchronously when no
// fresh snapshot is available.
func (n *NumaMemoryPressurePlugin) currentNumaSamples() map[int]numaZoneSample {
	n.snapshotMutex.RLock()
	snapshot := n.snapshot
	n.snapshotMutex.RUnlock()

	if snapshot != nil && snapshot.ok && time.Since(snapshot.sampledAt) < 2*n.samplePeriod() {
		return snapshot.samples
	}

	n.sampleNumaZoneInfo()

	n.snapshotMutex.RLock()
	defer n.snapshotMutex.RUnlock()
	return n.snapshot.samples
}

// samplePeriod returns the sampling period the sampler should use next. The fast
// period applies while any NUMA node is reported as under pressure.
func (n *NumaMemoryPressurePlugin) samplePeriod() time.Duration {
	conf := n.dynamicConfig.GetDynamicConfiguration()
	normal := conf.NumaSafeAvailableNormalSamplePeriod
	fast := conf.NumaSafeAvailableFastSamplePeriod

	n.pressureMutex.RLock()
	underPressure := n.isUnderNumaPressure
	n.pressureMutex.RUnlock()

	if underPressure && fast > 0 {
		return fast
	}
	if normal > 0 {
		return normal
	}
	return time.Second
}

// runNumaSampler samples zoneinfo continuously until the plugin is stopped.
func (n *NumaMemoryPressurePlugin) runNumaSampler() {
	for {
		if n.IsStopped() {
			return
		}

		n.sampleNumaZoneInfo()
		time.Sleep(n.samplePeriod())
	}
}

// setUnderPressure records whether any NUMA node is currently under pressure.
func (n *NumaMemoryPressurePlugin) setUnderPressure(underPressure bool) {
	n.pressureMutex.Lock()
	defer n.pressureMutex.Unlock()
	n.isUnderNumaPressure = underPressure
}

// safeAvailableScaleFactor returns the configured scale factor, falling back to
// the default when the dynamic configuration is missing or invalid.
func (n *NumaMemoryPressurePlugin) safeAvailableScaleFactor() float64 {
	scale := n.dynamicConfig.GetDynamicConfiguration().NumaSafeAvailableScaleFactor
	if scale < 1 {
		return 1.5
	}
	return scale
}

// emitNumaGateDecision publishes the gate ratio and whether a single node was
// suppressed because the aggregate still had headroom.
func (n *NumaMemoryPressurePlugin) emitNumaGateDecision(decision numaGateDecision) {
	state := metricsTagValueNumaGateOpen
	if !n.gateEnabled {
		state = metricsTagValueNumaGateDisabled
	} else if !decision.Open {
		state = metricsTagValueNumaGateClosed
	}

	_ = n.emitter.StoreFloat64(metricsNameNumaGateRatio, decision.Ratio, metrics.MetricTypeNameRaw,
		metrics.ConvertMapToTags(map[string]string{
			metricsTagKeyNumaGateState: state,
		})...)

	if n.gateEnabled && decision.NodeBelow && !decision.Open {
		_ = n.emitter.StoreInt64(metricsNameNumaGateSuppressed, 1, metrics.MetricTypeNameCount,
			metrics.ConvertMapToTags(map[string]string{
				metricsTagKeyNumaGateState: state,
			})...)
	}
}
