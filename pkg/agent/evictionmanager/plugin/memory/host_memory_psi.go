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

	staticconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/eviction"
)

// One host read pairs the cumulative PSI full counter with physical headroom.
// It needs neither reclaimable memory fields nor the kernel watermark scale.
type hostMemoryStallSample struct {
	at                                 time.Time
	fullTotalUS, freeBytes, totalBytes uint64
}

type hostMemoryPSIHistory struct {
	samples [3]hostMemoryStallSample
	count   int
	hit     bool
}

func (s *SystemPressureEvictionPlugin) sampleHostMemoryPSI() (bool, error) {
	// AQC can select host PSI after startup. Report an impossible cadence
	// through the detector's existing error path without blocking other sources.
	if err := s.hostPSIConfig.ValidateSamplingPeriod(s.syncPeriod); err != nil {
		return false, err
	}
	read := s.readHostMemoryStall
	if read == nil {
		read = readSystemHostMemoryStall
	}
	sample := read()
	err := s.hostMemoryPSI.observe(sample, time.Now(), s.hostPSIConfig)
	return s.hostMemoryPSI.hit, err
}

func (h *hostMemoryPSIHistory) fresh(now time.Time, maxAge time.Duration) bool {
	if h.count == 0 {
		return false
	}
	age := now.Sub(h.samples[h.count-1].at)
	return age >= 0 && age < maxAge
}

func (h *hostMemoryPSIHistory) observe(sample hostMemoryStallSample, now time.Time, cfg staticconfig.HostMemoryPSIConfiguration) error {
	if sample.at.IsZero() || now.Before(sample.at) || !now.Before(sample.at.Add(cfg.MaxAge)) ||
		sample.totalBytes == 0 || sample.freeBytes > sample.totalBytes {
		*h = hostMemoryPSIHistory{}
		return fmt.Errorf("host memory PSI sample unavailable")
	}
	if h.count > 0 {
		last := h.samples[h.count-1]
		gap := sample.at.Sub(last.at)
		switch {
		case gap < 0 || (gap == 0 && sample != last):
			*h = hostMemoryPSIHistory{}
			return fmt.Errorf("host memory PSI sample time is inconsistent")
		case gap == 0:
			return nil // Re-reading one observation does not create another interval.
		case gap > cfg.MaxGap || sample.totalBytes != last.totalBytes || sample.fullTotalUS < last.fullTotalUS:
			*h = hostMemoryPSIHistory{}
		}
	}
	if h.count == len(h.samples) {
		copy(h.samples[:], h.samples[1:])
		h.count--
	}
	h.samples[h.count] = sample
	h.count++
	h.hit = false
	if h.count != len(h.samples) || sample.at.Sub(h.samples[0].at) > cfg.Window ||
		float64(sample.freeBytes) >= math.Min(float64(cfg.LowFreeMaxBytes), float64(sample.totalBytes)*cfg.LowFreeCapacityFraction) {
		return nil
	}
	if memoryStallInterval(h.samples[0], h.samples[1], cfg.MinFullStallFraction) && memoryStallInterval(h.samples[1], sample, cfg.MinFullStallFraction) {
		h.hit = true
	}
	return nil
}

func memoryStallInterval(a, b hostMemoryStallSample, minFraction float64) bool {
	fraction := float64(b.fullTotalUS-a.fullTotalUS) / (b.at.Sub(a.at).Seconds() * 1e6)
	return fraction >= minFraction && fraction <= 1
}
