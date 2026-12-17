/*
Copyright 2022 The Katalyst Authors.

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

package resource

import (
	"context"
	"fmt"
	"math/bits"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/metacache"
	"github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/plugin/qosaware/reporter/manager"
	hmadvisor "github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/plugin/qosaware/resource"
	"github.com/kubewharf/katalyst-core/pkg/agent/sysadvisor/types"
	"github.com/kubewharf/katalyst-core/pkg/config"
	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
	"github.com/kubewharf/katalyst-core/pkg/config/agent/sysadvisor/qosaware/reporter"
	"github.com/kubewharf/katalyst-core/pkg/metaserver"
	"github.com/kubewharf/katalyst-core/pkg/metrics"
	"github.com/kubewharf/katalyst-core/pkg/util/general"
)

var _ manager.MemoryHeadroomManager = (*memoryHeadroomManagerImpl)(nil)

type memoryHeadroomManagerImpl struct {
	*GenericHeadroomManager
	current        *types.MemoryHeadroomSnapshot // guarded by the embedded manager lock
	lastGeneration uint64
	periodic       bool
}

func NewMemoryHeadroomManager(emitter metrics.MetricEmitter, meteServer *metaserver.MetaServer, metaCache metacache.MetaCache,
	conf *config.Configuration, headroomAdvisor hmadvisor.ResourceAdvisor,
) (manager.HeadroomManager, error) {
	gm := NewGenericHeadroomManager(
		v1.ResourceMemory,
		false,
		false,
		conf.HeadroomReporterSyncPeriod,
		headroomAdvisor,
		emitter,
		generateMemoryWindowOptions(conf.HeadroomReporterConfiguration),
		generateReclaimedMemoryOptionsFunc(conf.DynamicAgentConfiguration),
		meteServer,
		metaCache,
	)

	cm := &memoryHeadroomManagerImpl{
		GenericHeadroomManager: gm,
	}

	gm.finalizeResult = cm.finalize
	return cm, nil
}

// The memory override captures advisor inputs before taking the reporter lock.
// CPU continues to use GenericHeadroomManager.Run and its existing lock order.
func (m *memoryHeadroomManagerImpl) Run(ctx context.Context) {
	wait.UntilWithContext(ctx, m.sync, m.syncPeriod)
}

func (m *memoryHeadroomManagerImpl) sync(ctx context.Context) {
	sub, err := m.headroomAdvisor.GetSubAdvisor(types.QoSResourceMemory)
	if err != nil {
		general.ErrorS(err, "get memory headroom advisor")
		return
	}
	provider, ok := sub.(hmadvisor.MemoryResourceAdvisor)
	if !ok {
		general.Errorf("memory advisor has no complete snapshot source")
		return
	}
	s := provider.GetMemoryHeadroomSnapshot()
	m.Lock()
	defer m.Unlock()
	if s == nil {
		return
	}
	if s.Generation < m.lastGeneration {
		// An advice may have committed while this periodic read waited. Reuse
		// its newer input for the cycle, never restore the captured older one.
		s = m.current
	}
	m.current = s
	m.lastGeneration = s.Generation
	m.periodic = true
	defer func() { m.periodic = false }()
	if !m.available(s) {
		total, values := m.finalize(resource.Quantity{}, nil)
		if err := m.publishResult(total, values); err != nil {
			general.ErrorS(err, "publish unavailable memory headroom")
		}
		return
	}
	total := resource.Quantity{}
	for _, q := range s.CurrentHeadroom {
		total.Add(q)
	}
	m.syncWithHeadroom(total, s.CurrentHeadroom, GenericReclaimOptions{EnableReclaim: s.EnableReclaim, ReservedResourceForReport: s.ReservedForReport, MinReclaimedResourceForReport: s.MinForReport})
}

// finalize runs after the old smoothing/reserve/minimum/apportionment chain.
// Invalid input and a legitimate zero both publish explicit zero NUMA values.
func (m *memoryHeadroomManagerImpl) finalize(_ resource.Quantity, candidate map[int]resource.Quantity) (resource.Quantity, map[int]resource.Quantity) {
	s := m.current
	values := make(map[int]resource.Quantity)
	if s == nil {
		return resource.Quantity{}, values
	}
	valid := m.available(s)
	for n, current := range s.CurrentHeadroom {
		q := candidate[n].DeepCopy()
		if !valid || q.Sign() < 0 || current.Sign() < 0 {
			q = resource.Quantity{}
		} else {
			if q.Cmp(current) > 0 {
				q = current.DeepCopy()
			}
			if cap, ok := s.SafeCapacity[n]; ok {
				if cap.Sign() < 0 {
					q = resource.Quantity{}
				} else if q.Cmp(cap) > 0 {
					q = cap.DeepCopy()
				}
			}
		}
		values[n] = q
	}
	if valid {
		// CurrentHeadroom is before reserve; the published candidate is after
		// reserve. Bound their totals in the same units before limiting recovery.
		currentTotal := memoryHeadroomTotal(s.CurrentHeadroom)
		bound := currentTotal.DeepCopy()
		bound.Sub(s.ReservedForReport)
		if bound.Cmp(s.MinForReport) < 0 {
			bound = s.MinForReport.DeepCopy()
		}
		if bound.Sign() < 0 {
			bound = resource.Quantity{}
		}
		if bound.Cmp(currentTotal) > 0 {
			bound = currentTotal
		}
		limitMemoryHeadroomTotal(values, bound)
		m.limitRecovery(values)
	}
	total := memoryHeadroomTotal(values)
	general.InfoSV(4, "constrained memory headroom", "generation", s.Generation, "result", values, "reason", s.Reason, "periodic", m.periodic)
	return total, values
}

func memoryHeadroomTotal(values map[int]resource.Quantity) resource.Quantity {
	total := resource.Quantity{}
	for _, q := range values {
		total.Add(q)
	}
	return total
}

// Only reduce existing allocations; a truncated NUMA never refills another.
// Integer arithmetic avoids overflow and round-up past a byte-level hard cap.
func limitMemoryHeadroomTotal(values map[int]resource.Quantity, limit resource.Quantity) {
	total := memoryHeadroomTotal(values)
	if total.Cmp(limit) <= 0 || total.Sign() <= 0 {
		return
	}
	if limit.Sign() <= 0 {
		for n := range values {
			values[n] = resource.Quantity{}
		}
		return
	}
	denominator, numerator := uint64(total.Value()), uint64(limit.Value())
	for n, q := range values {
		// numerator < denominator and q <= total guarantee a fitting quotient.
		hi, lo := bits.Mul64(uint64(q.Value()), numerator)
		share, _ := bits.Div64(hi, lo, denominator)
		values[n] = *resource.NewQuantity(int64(share), resource.BinarySI)
	}
}

// The final published values, not the window's unbounded internal last value,
// own recovery. RPC can only decrease; a periodic cycle shares one total budget.
func (m *memoryHeadroomManagerImpl) limitRecovery(values map[int]resource.Quantity) {
	if m.lastReportResult == nil {
		return
	}
	increases := make(map[int]resource.Quantity)
	for n, q := range values {
		last := m.lastNUMAReportResult[n]
		if q.Cmp(last) <= 0 {
			continue
		}
		step := q.DeepCopy()
		step.Sub(last)
		if !m.periodic || step.Cmp(m.slidingWindowOptions.MinStep) < 0 {
			values[n] = last.DeepCopy()
			continue
		}
		if step.Cmp(m.slidingWindowOptions.MaxStep) > 0 {
			step = m.slidingWindowOptions.MaxStep.DeepCopy()
		}
		values[n] = last.DeepCopy()
		increases[n] = step
	}
	base := memoryHeadroomTotal(values)
	target := base.DeepCopy()
	target.Add(memoryHeadroomTotal(increases))
	budget := m.slidingWindowOptions.MaxStep.DeepCopy()
	if target.Cmp(*m.lastReportResult) > 0 {
		step := target.DeepCopy()
		step.Sub(*m.lastReportResult)
		if step.Cmp(m.slidingWindowOptions.MinStep) < 0 {
			return
		}
	}
	// Decreases remain immediate. They can offset growth without violating
	// the total step, but never permit an individual NUMA to exceed its step.
	budget.Add(*m.lastReportResult)
	budget.Sub(base)
	limitMemoryHeadroomTotal(increases, budget)
	for n, step := range increases {
		q := values[n]
		q.Add(step)
		values[n] = q
	}
}

func (m *memoryHeadroomManagerImpl) available(s *types.MemoryHeadroomSnapshot) bool {
	return s.Valid && s.EnableReclaim && m.fresh(s) && m.getReclaimOptions().EnableReclaim
}

func (m *memoryHeadroomManagerImpl) fresh(s *types.MemoryHeadroomSnapshot) bool {
	return !s.SampleStartedAt.IsZero() && time.Since(s.SampleStartedAt) < 2*m.syncPeriod
}

func (m *memoryHeadroomManagerImpl) ConstrainMemoryHeadroom(s *types.MemoryHeadroomSnapshot) (map[int]resource.Quantity, error) {
	if s == nil {
		return nil, fmt.Errorf("memory headroom snapshot missing")
	}
	m.Lock()
	defer m.Unlock()
	if s.Generation < m.lastGeneration {
		return nil, fmt.Errorf("obsolete memory headroom generation")
	}
	m.current = s.Clone()
	m.periodic = false
	total, values := m.finalize(resource.Quantity{}, m.lastNUMAReportResult)
	m.lastGeneration = s.Generation
	if err := m.publishResult(total, values); err != nil {
		return nil, err
	}
	return m.getLastNUMAReportResult()
}

func generateMemoryWindowOptions(conf *reporter.HeadroomReporterConfiguration) GenericSlidingWindowOptions {
	return GenericSlidingWindowOptions{
		SlidingWindowTime: conf.HeadroomReporterSlidingWindowTime,
		MinStep:           conf.HeadroomReporterSlidingWindowMinStep[v1.ResourceMemory],
		MaxStep:           conf.HeadroomReporterSlidingWindowMaxStep[v1.ResourceMemory],
		AggregateFunc:     conf.HeadroomReporterSlidingWindowAggregateFunction,
		AggregateArgs:     conf.HeadroomReporterSlidingWindowAggregateArguments,
	}
}

func generateReclaimedMemoryOptionsFunc(conf *dynamic.DynamicAgentConfiguration) GetGenericReclaimOptionsFunc {
	return func() GenericReclaimOptions {
		current := conf.GetDynamicConfiguration()
		return GenericReclaimOptions{
			EnableReclaim:                 current.EnableReclaim,
			ReservedResourceForReport:     current.ReservedResourceForReport[v1.ResourceMemory],
			MinReclaimedResourceForReport: current.MinReclaimedResourceForReport[v1.ResourceMemory],
		}
	}
}
