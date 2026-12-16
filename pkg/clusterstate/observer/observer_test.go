/*
Copyright The Kubernetes Authors.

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

package observer

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
)

type lockAssertingNodeGroup struct {
	*testprovider.TestNodeGroup
	assertUnlocked func(op string)
}

func (ng *lockAssertingNodeGroup) TargetSize(ctx context.Context) (int, error) {
	ng.assertUnlocked("TargetSize")
	return ng.TestNodeGroup.TargetSize(ctx)
}

func TestRefreshTargetSizes(t *testing.T) {
	ctx := t.Context()

	t.Run("separates running and async upcoming node groups", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("running-ng", 0, 10, 3)
		provider.AddUpcomingNodeGroup("upcoming-ng", 0, 10, 2)

		o := New(provider, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"upcoming-ng": true},
		}))

		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.Len(t, obs.RunningNodeGroups, 1)
		assert.Equal(t, "running-ng", obs.RunningNodeGroups[0].Id())
		assert.Equal(t, map[string]int{"running-ng": 3}, obs.TargetSizes)
		assert.Equal(t, map[string]int{"running-ng": 3, "upcoming-ng": 2}, obs.AllTargetSizes())
	})

	t.Run("partial and total TargetSize failures publish snapshot and return joined error", func(t *testing.T) {
		failingNG := &mockprovider.NodeGroup{}
		failingNG.On("Id").Return("broken")
		failingNG.On("TargetSize", mock.Anything).Return(0, errors.New("target size boom"))

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("healthy", 0, 10, 5)
		provider.InsertNodeGroup(failingNG)

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.ErrorContains(t, err, "node group broken")
		require.NotNil(t, obs)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.TargetSizes)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.AllTargetSizes())
	})

	t.Run("nil cloudProvider returns error and nil Observation is safe", func(t *testing.T) {
		o := New(nil, nil)
		obs, err := o.RefreshTargetSizes(ctx)
		assert.Nil(t, obs)
		assert.ErrorContains(t, err, "cloud provider is nil")
		assert.Empty(t, obs.AllTargetSizes())
		assert.NotNil(t, obs.AllTargetSizes())
	})

	t.Run("holds no lock during TargetSize RPC", func(t *testing.T) {
		var o *ClusterObserver
		called := 0
		base := testprovider.NewTestCloudProviderBuilder().Build()
		ng := &lockAssertingNodeGroup{
			TestNodeGroup: base.BuildNodeGroup("ng1", 0, 10, 4, true, false, "", nil),
			assertUnlocked: func(op string) {
				called++
				locked := o.historyMu.TryLock()
				assert.True(t, locked, "expected historyMu to be unlocked during %s", op)
				if locked {
					o.historyMu.Unlock()
				}
			},
		}
		base.InsertNodeGroup(ng)
		o = New(base)

		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, called)
		assert.Equal(t, map[string]int{"ng1": 4}, obs.TargetSizes)
	})
}
