package memory

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pluginapi "github.com/kubewharf/katalyst-api/pkg/protocol/evictionplugin/v1alpha1"
	"github.com/kubewharf/katalyst-core/pkg/config/agent/dynamic"
)

func TestSystemPressureDetectorOwnsPreparationAndPublication(t *testing.T) {
	conf := dynamic.NewConfiguration()
	conf.EnableSystemLevelEviction = true
	conf.SystemEvictionPolicy = exprPtr("system-watermark")
	conf.SystemReclaimedEvictionPolicy = exprPtr("disabled")
	p := &SystemPressureEvictionPlugin{emitter: &branchMetrics{}, dynamicConfig: dynamic.NewDynamicAgentConfiguration(), syncPeriod: time.Minute}
	p.dynamicConfig.SetDynamicConfiguration(conf)
	prepared, sampled, published, inactive := 0, 0, 0, 0
	p.detectors = []systemPressureDetector{{source: "system-watermark",
		prepare: func(context.Context, *SystemPressureEvictionPlugin, *dynamic.Configuration) func(*SystemPressureEvictionPlugin) {
			prepared++
			return func(worker *SystemPressureEvictionPlugin) { worker.watermarkSampleTime = time.Now() }
		},
		sample: func(worker *SystemPressureEvictionPlugin, _ *dynamic.Configuration) (systemPressureResult, error) {
			sampled++
			require.False(t, worker.watermarkSampleTime.IsZero())
			return systemPressureResult{fullEviction: true}, nil
		},
		publish: func(owner, worker *SystemPressureEvictionPlugin) {
			published++
			owner.watermarkSampleTime = worker.watermarkSampleTime
		},
		inactive: func(*SystemPressureEvictionPlugin) { inactive++ },
	}}
	p.detectSystemPressures(context.Background())
	require.Equal(t, 1, prepared)
	require.Equal(t, 1, sampled)
	require.Equal(t, 1, published)
	require.False(t, p.watermarkSampleTime.IsZero())
	conf = dynamic.NewConfiguration()
	conf.EnableSystemLevelEviction = false
	p.dynamicConfig.SetDynamicConfiguration(conf)
	p.detectSystemPressures(context.Background())
	require.Equal(t, 1, inactive)
	require.Equal(t, 1, prepared)
	require.Equal(t, 1, sampled)
	require.Equal(t, 1, published)
	require.False(t, p.evictionTriggered)
	require.False(t, p.reclaimedEvictionTriggered)
	require.True(t, p.detectionTime.IsZero())
	require.False(t, p.detectors[0].sampled)
	require.Equal(t, systemPressureResult{}, p.detectors[0].result)
	// A subsequent enabled round prepares and samples anew instead of inheriting
	// the disabled round's decision or bypassing source lifecycle callbacks.
	conf = dynamic.NewConfiguration()
	conf.EnableSystemLevelEviction = true
	conf.SystemEvictionPolicy = exprPtr("system-watermark")
	conf.SystemReclaimedEvictionPolicy = exprPtr("disabled")
	p.dynamicConfig.SetDynamicConfiguration(conf)
	p.detectSystemPressures(context.Background())
	require.Equal(t, 2, prepared)
	require.Equal(t, 2, sampled)
	require.Equal(t, 2, published)
	require.Equal(t, 1, inactive)
	require.True(t, p.evictionTriggered)
}

func TestSystemPressurePublishesBeforeSlowSource(t *testing.T) {
	conf := dynamic.NewConfiguration()
	conf.EnableSystemLevelEviction = true
	conf.SystemEvictionPolicy = exprPtr("system-watermark || workload-mem-psi")
	conf.SystemReclaimedEvictionPolicy = exprPtr("disabled")
	p := &SystemPressureEvictionPlugin{emitter: &branchMetrics{}, dynamicConfig: dynamic.NewDynamicAgentConfiguration(), syncPeriod: time.Minute}
	p.dynamicConfig.SetDynamicConfiguration(conf)
	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	p.detectors = []systemPressureDetector{
		{source: "system-watermark", sample: func(*SystemPressureEvictionPlugin, *dynamic.Configuration) (systemPressureResult, error) {
			return systemPressureResult{fullEviction: true}, nil
		}},
		{source: "workload-mem-psi", sample: func(*SystemPressureEvictionPlugin, *dynamic.Configuration) (systemPressureResult, error) {
			close(entered)
			<-release
			return systemPressureResult{}, nil
		}},
	}
	go func() { p.detectSystemPressures(context.Background()); close(finished) }()
	<-entered
	response := make(chan *pluginapi.ThresholdMetResponse, 1)
	go func() { r, _ := p.ThresholdMet(context.Background(), nil); response <- r }()
	var r *pluginapi.ThresholdMetResponse
	select {
	case r = <-response:
	case <-time.After(time.Second):
	}
	staleWasRejected := true
	if r != nil {
		p.Lock()
		p.detectors[0].sampledAt = time.Now().Add(-4 * p.syncPeriod)
		p.Unlock()
		stale, err := p.ThresholdMet(context.Background(), nil)
		staleWasRejected = err == nil && stale.MetType == pluginapi.ThresholdMetType_NOT_MET
	}
	close(release)
	<-finished
	require.True(t, staleWasRejected, "slow later source must not keep earlier pressure fresh")
	require.NotNil(t, r, "ThresholdMet must not wait for the slow PSI source")
	require.Equal(t, pluginapi.ThresholdMetType_HARD_MET, r.MetType)
}

func TestSystemPressureRejectsOldSamplingConfiguration(t *testing.T) {
	conf := dynamic.NewConfiguration()
	conf.EnableSystemLevelEviction = true
	conf.SystemEvictionPolicy = exprPtr("system-watermark")
	conf.SystemReclaimedEvictionPolicy = exprPtr("disabled")
	p := &SystemPressureEvictionPlugin{emitter: &branchMetrics{}, dynamicConfig: dynamic.NewDynamicAgentConfiguration(), syncPeriod: time.Minute}
	p.dynamicConfig.SetDynamicConfiguration(conf)
	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	p.detectors = []systemPressureDetector{{source: "system-watermark", sample: func(*SystemPressureEvictionPlugin, *dynamic.Configuration) (systemPressureResult, error) {
		close(entered)
		<-release
		return systemPressureResult{fullEviction: true}, nil
	}}}
	go func() { p.detectSystemPressures(context.Background()); close(finished) }()
	<-entered
	disabled := dynamic.NewConfiguration()
	disabled.EnableSystemLevelEviction = false
	p.dynamicConfig.SetDynamicConfiguration(disabled)
	close(release)
	<-finished
	r, err := p.ThresholdMet(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, pluginapi.ThresholdMetType_NOT_MET, r.MetType)
	p.Lock()
	require.False(t, p.evictionTriggered)
	p.Unlock()
}
