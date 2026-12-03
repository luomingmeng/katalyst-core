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

package metaserver

import (
	"testing"

	"github.com/stretchr/testify/require"
	cliflag "k8s.io/component-base/cli/flag"

	metaconfig "github.com/kubewharf/katalyst-core/pkg/config/agent/metaserver"
)

func TestKubeletMemoryCollectionHasNoIndependentFlag(t *testing.T) {
	t.Parallel()
	o := NewMetricFetcherOptions()
	fss := &cliflag.NamedFlagSets{}
	o.AddFlags(fss)
	require.Nil(t, fss.FlagSet("metric-server").Lookup("metric-kubelet-memory-pressure-enabled"))
	c := &metaconfig.MetricConfiguration{KubeletMetricConfiguration: &metaconfig.KubeletMetricConfiguration{}, RodanMetricConfiguration: &metaconfig.RodanMetricConfiguration{}}
	require.NoError(t, o.ApplyTo(c))
	require.Contains(t, c.MetricProvisions, metaconfig.MetricProvisionerKubelet)
}
