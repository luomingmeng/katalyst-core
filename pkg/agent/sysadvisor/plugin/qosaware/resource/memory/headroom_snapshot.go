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
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/kubewharf/katalyst-core/pkg/agent/qrm-plugins/memory/dynamicpolicy/memoryadvisor"
	"github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/plugin/qosaware/resource/helper"
	"github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/types"
	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	"github.com/kubewharf/katalyst-core/pkg/util/cgroup/common"
	cgroupmgr "github.com/kubewharf/katalyst-core/pkg/util/cgroup/manager"
	"github.com/kubewharf/katalyst-core/pkg/util/reclaim"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// Only mapped, actual NUMA-bound budgets are capped. A non-binding parent has a
// single global limit and cannot establish independent per-NUMA capacities.
func (ra *memoryResourceAdvisor) newHeadroomSnapshot(start time.Time, conf *dynamic.Configuration) *types.MemoryHeadroomSnapshot {
	ra.headroomGeneration++
	s := &types.MemoryHeadroomSnapshot{Generation: ra.headroomGeneration, SampleStartedAt: start,
		CurrentHeadroom: make(map[int]resource.Quantity), SafeCapacity: make(map[int]resource.Quantity),
		GuardTargets: make(map[string]int64), ReadLimits: make(map[string]uint64),
		EnableReclaim: conf.EnableReclaim, ReservedForReport: conf.ReservedResourceForReport[v1.ResourceMemory].DeepCopy(),
		MinForReport: conf.MinReclaimedResourceForReport[v1.ResourceMemory].DeepCopy(), Reason: "incomplete_update"}
	for _, n := range ra.metaServer.CPUDetails.NUMANodes().ToSliceInt() {
		s.CurrentHeadroom[n] = resource.Quantity{}
	}
	return s
}

func (ra *memoryResourceAdvisor) completeHeadroomSnapshot(s *types.MemoryHeadroomSnapshot, conf *dynamic.Configuration, guardSucceeded bool, guardAdvices []types.ExtraMemoryAdvices) error {
	for _, p := range ra.headroomPolices {
		_, values, err := p.GetHeadroom()
		if err != nil {
			continue
		}
		for n, q := range values {
			if _, exists := s.CurrentHeadroom[n]; !exists || q.Sign() < 0 {
				return fmt.Errorf("invalid current NUMA headroom %d", n)
			}
			s.CurrentHeadroom[n] = q.DeepCopy()
		}
		s.Valid = true
		s.Reason = "current_policy"
		break
	}
	if !s.Valid {
		return fmt.Errorf("no valid current memory headroom")
	}
	if !conf.EnableReclaim || !conf.MemoryGuardConfiguration.Enable || ra.guardPlugin == nil {
		return nil
	}
	if !guardSucceeded {
		s.Valid = false
		return fmt.Errorf("memory guard unavailable")
	}
	for _, a := range guardAdvices {
		raw, ok := a.Values[string(memoryadvisor.ControlKnobKeyMemoryLimitInBytes)]
		if !ok {
			continue
		}
		target, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			s.Valid = false
			return fmt.Errorf("invalid guard target for %s", a.CgroupPath)
		}
		path := filepath.Clean(a.CgroupPath)
		if old, ok := s.GuardTargets[path]; ok && old != target {
			s.Valid = false
			return fmt.Errorf("conflicting guard targets for %s", path)
		}
		s.GuardTargets[path] = target
	}
	actual, err := helper.GetActualNUMABindingNUMAsForReclaimedCores(ra.metaReader)
	if err != nil {
		s.Valid = false
		return err
	}
	ratio := conf.MemoryUtilBasedConfiguration.MaxOversoldRate
	if ratio <= 0 {
		ratio = 1
	}
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) {
		s.Valid = false
		return fmt.Errorf("invalid memory oversold rate")
	}
	pathNUMA := make(map[string]int)
	for n, paths := range ra.numaHeadroomPaths {
		for _, p := range paths {
			clean := filepath.Clean(p)
			if old, ok := pathNUMA[clean]; ok && old != n {
				s.Valid = false
				return fmt.Errorf("reclaim path %s belongs to multiple NUMAs", clean)
			}
			pathNUMA[clean] = n
		}
	}
	for _, n := range actual.ToSliceInt() {
		paths := make(map[string]struct{})
		for _, p := range ra.numaHeadroomPaths[n] {
			paths[filepath.Clean(p)] = struct{}{}
		}
		// MemoryGuard copies a shared budget to consumer roots; summing arbitrary
		// roots would claim independent enforcement that does not exist today.
		if len(paths) != 1 {
			s.Valid = false
			return fmt.Errorf("NUMA %d budget must have one unique consumer path", n)
		}
		for p := range paths {
			target, ok := s.GuardTargets[p]
			if !ok || target < 0 {
				s.Valid = false
				return fmt.Errorf("NUMA %d guard target unavailable", n)
			}
			limit, err := ra.readHeadroomLimit(p)
			if err != nil {
				s.Valid = false
				return err
			}
			s.ReadLimits[p] = limit
			effective := math.Min(float64(target), float64(limit))
			pct := reclaim.GetReclaimedPercentageByPath(conf, p)
			if _, known := reclaim.GetConsumerNameByPath(p); !known {
				s.Valid = false
				return fmt.Errorf("unknown reclaim owner for %s", p)
			}
			if pct < 0 || pct > 100 {
				s.Valid = false
				return fmt.Errorf("invalid reclaim percentage for %s", p)
			}
			cap := effective * pct / 100 * ratio
			if math.IsNaN(cap) || math.IsInf(cap, 0) || cap >= float64(math.MaxInt64) {
				s.Valid = false
				return fmt.Errorf("invalid NUMA %d logical memory capacity", n)
			}
			s.SafeCapacity[n] = *resource.NewQuantity(int64(cap), resource.BinarySI)
		}
	}
	s.Reason = "current_policy_and_guard"
	return nil
}

func (ra *memoryResourceAdvisor) readHeadroomLimit(path string) (uint64, error) {
	if ra.headroomLimitReader != nil {
		return ra.headroomLimitReader(path)
	}
	abs := common.GetAbsCgroupPath(common.CgroupSubsysMemory, path)
	before, err := os.Stat(abs)
	if err != nil {
		return 0, err
	}
	stats, err := cgroupmgr.GetMemoryWithAbsolutePath(abs)
	if err != nil {
		return 0, err
	}
	after, err := os.Stat(abs)
	if err != nil {
		return 0, err
	}
	if !os.SameFile(before, after) || stats == nil {
		return 0, fmt.Errorf("cgroup identity changed while reading %s", path)
	}
	return stats.Limit, nil
}

func (ra *memoryResourceAdvisor) GetMemoryHeadroomSnapshot() *types.MemoryHeadroomSnapshot {
	ra.mutex.RLock()
	defer ra.mutex.RUnlock()
	return ra.headroomSnapshot.Clone()
}
