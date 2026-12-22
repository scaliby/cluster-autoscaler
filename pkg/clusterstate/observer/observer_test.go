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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupconfig"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func failingTargetSizeNodeGroup(id string, targetSizeErr error) *mockprovider.NodeGroup {
	ng := &mockprovider.NodeGroup{}
	ng.On("Id").Return(id)
	ng.On("TargetSize").Return(0, targetSizeErr)
	return ng
}

type hookCloudProvider struct {
	cloudprovider.CloudProvider
	onNodeGroups       func()
	onNodeGroupForNode func(*apiv1.Node)
	hasInstanceFn      func(*apiv1.Node) (bool, error)
}

func (p *hookCloudProvider) NodeGroups(ctx context.Context) []cloudprovider.NodeGroup {
	if p.onNodeGroups != nil {
		p.onNodeGroups()
	}
	return p.CloudProvider.NodeGroups(ctx)
}

func (p *hookCloudProvider) NodeGroupForNode(ctx context.Context, node *apiv1.Node) (cloudprovider.NodeGroup, error) {
	if p.onNodeGroupForNode != nil {
		p.onNodeGroupForNode(node)
	}
	return p.CloudProvider.NodeGroupForNode(ctx, node)
}

func (p *hookCloudProvider) HasInstance(ctx context.Context, node *apiv1.Node) (bool, error) {
	if p.hasInstanceFn != nil {
		return p.hasInstanceFn(node)
	}
	return p.CloudProvider.HasInstance(ctx, node)
}

type stubTimeoutConfig struct {
	startupByNG   map[string]time.Duration
	startupErr    map[string]error
	provisionByNG map[string]time.Duration
	provisionErr  map[string]error
}

func (s *stubTimeoutConfig) GetMaxNodeStartupTime(_ context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	if err, ok := s.startupErr[ng.Id()]; ok {
		return 0, err
	}
	return s.startupByNG[ng.Id()], nil
}

func (s *stubTimeoutConfig) GetMaxNodeProvisionTime(_ context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	if err, ok := s.provisionErr[ng.Id()]; ok {
		return 0, err
	}
	return s.provisionByNG[ng.Id()], nil
}

type mutableInstancesNodeGroup struct {
	*testprovider.TestNodeGroup
	instances []cloudprovider.Instance
	nodesErr  error
}

func (ng *mutableInstancesNodeGroup) Nodes(_ context.Context) ([]cloudprovider.Instance, error) {
	if ng.nodesErr != nil {
		return nil, ng.nodesErr
	}
	return ng.instances, nil
}

func TestRefreshTargetSizes(t *testing.T) {
	ctx := t.Context()

	t.Run("separates running and upcoming node groups and updates Latest", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("running-ng", 0, 10, 3)
		provider.AddUpcomingNodeGroup("upcoming-ng", 0, 10, 2)

		optionApplied := false
		o := New(provider, nil, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"upcoming-ng": true},
		}), WithAsyncNodeGroupStateChecker(nil), func(*ClusterObserver) {
			optionApplied = true
		})
		assert.True(t, optionApplied)
		assert.Nil(t, o.Latest())

		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.NotNil(t, obs)
		require.Len(t, obs.RunningNodeGroups, 1)
		assert.Equal(t, "running-ng", obs.RunningNodeGroups[0].Id())
		assert.Equal(t, sets.New("upcoming-ng"), obs.UpcomingNodeGroupIDs)
		assert.Equal(t, map[string]int{"running-ng": 3}, obs.RunningTargetSizes)
		assert.Equal(t, map[string]int{"running-ng": 3, "upcoming-ng": 2}, obs.TargetSizes)
		assert.Same(t, obs, o.Latest())
	})

	t.Run("empty provider returns empty non-nil maps", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.NotNil(t, obs)
		assert.NotNil(t, obs.TargetSizes)
		assert.NotNil(t, obs.RunningTargetSizes)
		assert.Empty(t, obs.TargetSizes)
		assert.Empty(t, obs.RunningNodeGroups)
	})

	t.Run("partial TargetSize failure returns partial snapshot and joined errors", func(t *testing.T) {
		err1 := errors.New("could not find vmss: broken-1")
		err2 := errors.New("rate limit exceeded")

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("healthy", 1, 10, 5)
		provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken-1", err1))
		provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken-2", err2))

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, err1)
		assert.ErrorIs(t, err, err2)
		assert.ErrorContains(t, err, "node group broken-1")
		assert.ErrorContains(t, err, "node group broken-2")
		require.NotNil(t, obs)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.TargetSizes)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.RunningTargetSizes)
		assert.Len(t, obs.RunningNodeGroups, 3)
	})

	t.Run("total TargetSize failure returns empty non-nil target sizes and joined error", func(t *testing.T) {
		errBroken := errors.New("could not find vmss: broken")

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken", errBroken))

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, errBroken)
		assert.ErrorContains(t, err, "node group broken")
		require.NotNil(t, obs)
		assert.NotNil(t, obs.TargetSizes)
		assert.Empty(t, obs.TargetSizes)
	})

	t.Run("carries forward non-target-size fields from previous Latest", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 4)

		now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		o := New(provider)
		prev := &Observation{
			AutoscaledNodeGroupsCount:      2,
			AutoprovisionedNodeGroupsCount: 1,
			TotalReadiness:                 Readiness{Ready: []string{"n1"}, Time: now},
			PerNodeGroupReadiness:          map[string]Readiness{"ng1": {Ready: []string{"n1"}, Time: now}},
			UnregisteredNodes:              map[string]UnregisteredNode{"u1": {UnregisteredSince: now}},
			DeletedNodes:                   sets.New("d1"),
			Instances:                      map[string][]cloudprovider.Instance{"ng1": {{Id: "n1"}}},
			PreviousInstances:              map[string][]cloudprovider.Instance{"ng1": {{Id: "n0"}}},
			ObservedAt:                     now,
		}
		o.latest.Store(prev)

		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"ng1": 4}, obs.TargetSizes)
		assert.Equal(t, 2, obs.AutoscaledNodeGroupsCount)
		assert.Equal(t, 1, obs.AutoprovisionedNodeGroupsCount)
		assert.Equal(t, prev.TotalReadiness, obs.TotalReadiness)
		assert.Equal(t, prev.PerNodeGroupReadiness, obs.PerNodeGroupReadiness)
		assert.Equal(t, prev.UnregisteredNodes, obs.UnregisteredNodes)
		assert.Equal(t, prev.DeletedNodes, obs.DeletedNodes)
		assert.Equal(t, prev.Instances, obs.Instances)
		assert.Equal(t, prev.PreviousInstances, obs.PreviousInstances)
		assert.Equal(t, now, obs.ObservedAt)
	})

	t.Run("stale RefreshTargetSizes does not overwrite a newer Latest observation", func(t *testing.T) {
		base := testprovider.NewTestCloudProviderBuilder().Build()
		base.AddNodeGroup("ng1", 0, 10, 1)

		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var callCount atomic.Int32
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroups: func() {
				if callCount.Add(1) == 1 {
					close(firstEntered)
					<-releaseFirst
				}
			},
		}

		o := New(provider)
		var firstObs *Observation
		var firstErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			firstObs, firstErr = o.RefreshTargetSizes(ctx)
		}()

		<-firstEntered
		base.GetNodeGroup("ng1").(*testprovider.TestNodeGroup).SetTargetSize(5)
		secondObs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"ng1": 5}, secondObs.TargetSizes)
		assert.Same(t, secondObs, o.Latest())

		close(releaseFirst)
		<-done
		require.NoError(t, firstErr)
		require.NotNil(t, firstObs)
		// Latest() must remain secondObs (target=5), not rolled back by firstObs.
		assert.Same(t, secondObs, o.Latest())
		assert.Equal(t, map[string]int{"ng1": 5}, o.Latest().TargetSizes)
	})
}

func TestLifecycleAndCacheDelegation(t *testing.T) {
	ctx := t.Context()

	t.Run("nil and zero-value observer lifecycle and cache calls are safe", func(t *testing.T) {
		var nilObs *ClusterObserver
		nilObs.Start()
		nilObs.Stop()
		nilObs.RefreshNodeInstancesCache(ctx)
		nilObs.InvalidateNodeInstancesCacheEntry(ctx, nil)
		assert.Nil(t, nilObs.Latest())

		zero := &ClusterObserver{}
		zero.Start()
		zero.Stop()
		zero.RefreshNodeInstancesCache(ctx)
		zero.InvalidateNodeInstancesCacheEntry(ctx, nil)
		assert.Nil(t, zero.Latest())

		noCP := New(nil)
		noCP.Start()
		noCP.Stop()
		noCP.RefreshNodeInstancesCache(ctx)
		noCP.InvalidateNodeInstancesCacheEntry(ctx, nil)
	})

	t.Run("stop before start prevents background refresh", func(t *testing.T) {
		var refreshes atomic.Int32
		base := testprovider.NewTestCloudProviderBuilder().Build()
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroups:  func() { refreshes.Add(1) },
		}

		o := New(provider)
		o.Stop()
		o.Start()
		o.Stop()
		time.Sleep(20 * time.Millisecond)
		assert.Equal(t, int32(0), refreshes.Load())
	})

	t.Run("concurrent interleaved Start and Stop are race-free", func(t *testing.T) {
		var refreshes atomic.Int32
		refreshed := make(chan struct{}, 1)
		base := testprovider.NewTestCloudProviderBuilder().Build()
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroups: func() {
				refreshes.Add(1)
				select {
				case refreshed <- struct{}{}:
				default:
				}
			},
		}

		o := New(provider)
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				o.Start()
			}()
		}
		wg.Wait()
		<-refreshed
		assert.Equal(t, int32(1), refreshes.Load())

		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				o.Stop()
			}()
		}
		wg.Wait()
	})

	t.Run("targeted invalidation refetches only invalidated group while other stays cached", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)
		provider.AddNodeGroup("ng2", 0, 10, 1)
		provider.AddNode("ng1", BuildTestNode("ng1-1", 1000, 1000))
		provider.AddNode("ng2", BuildTestNode("ng2-1", 1000, 1000))

		o := New(provider)
		o.RefreshNodeInstancesCache(ctx)

		// Add nodes to both groups; only ng1 is invalidated.
		provider.AddNode("ng1", BuildTestNode("ng1-2", 1000, 1000))
		provider.AddNode("ng2", BuildTestNode("ng2-2", 1000, 1000))
		o.InvalidateNodeInstancesCacheEntry(ctx, nil)
		o.InvalidateNodeInstancesCacheEntry(ctx, provider.GetNodeGroup("ng1"))

		instances, err := o.instancesCache.GetCloudProviderNodeInstances(ctx)
		require.NoError(t, err)
		assert.Len(t, instances["ng1"], 2)
		assert.Len(t, instances["ng2"], 1)
	})
}

func TestObserve(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	t.Run("nil observer or nil cloud provider returns error", func(t *testing.T) {
		var nilObs *ClusterObserver
		obs, err := nilObs.Observe(ctx, nil, now)
		assert.Error(t, err)
		assert.Nil(t, obs)

		noCP := New(nil)
		obs, err = noCP.Observe(ctx, nil, now)
		assert.Error(t, err)
		assert.Nil(t, obs)
	})

	t.Run("full observation captures counts, readiness, deleted/unregistered history, and deep-clones instances", func(t *testing.T) {
		base := testprovider.NewTestCloudProviderBuilder().Build()
		base.AddNodeGroup("ng-auto", 0, 10, 2)
		base.AddAutoprovisionedNodeGroup("ng-nap", 0, 10, 1, "m1")
		base.AddUpcomingNodeGroup("ng-upcoming", 0, 10, 3)

		sharedErrInfo := &cloudprovider.InstanceErrorInfo{
			ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
			ErrorCode:    "STOCKOUT",
			ErrorMessage: "initial message",
		}
		sharedStatus := &cloudprovider.InstanceStatus{
			State:     cloudprovider.InstanceCreating,
			ErrorInfo: sharedErrInfo,
		}
		readyNode := BuildTestNode("ng-auto-1", 1000, 1000)
		SetNodeReadyState(readyNode, true, now.Add(-time.Hour))
		readyNode.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))

		// Explicit MaxNodeStartupTime == 0 on ng-auto makes a fresh unready node Unready (not NotStarted).
		unreadyZeroStartup := BuildTestNode("ng-auto-2", 1000, 1000)
		SetNodeReadyState(unreadyZeroStartup, false, now.Add(-5*time.Second))
		unreadyZeroStartup.CreationTimestamp = metav1.NewTime(now.Add(-5 * time.Second))

		// Deleted via HasInstance == false.
		deletedByProvider := BuildTestNode("ng-nap-del", 1000, 1000)
		SetNodeReadyState(deletedByProvider, true, now.Add(-time.Hour))
		deletedByProvider.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))

		// Deleted via ErrNotImplemented + ToBeDeleted taint fallback.
		deletedByTaint := BuildTestNode("taint-del", 1000, 1000)
		SetNodeReadyState(deletedByTaint, true, now.Add(-time.Hour))
		deletedByTaint.Spec.Taints = []apiv1.Taint{{Key: taints.ToBeDeletedTaint, Effect: apiv1.TaintEffectNoSchedule}}

		// Non-ErrNotImplemented error falls back to ToBeDeleted check (no taint -> not deleted, unmanaged -> NotStarted).
		unmanagedNotStarted := BuildTestNode("unmanaged-1", 1000, 1000)
		SetNodeReadyState(unmanagedNotStarted, false, now.Add(-time.Minute))
		unmanagedNotStarted.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))

		base.AddNode("ng-auto", readyNode)
		base.AddNode("ng-auto", unreadyZeroStartup)
		base.AddNode("ng-nap", deletedByProvider)

		ngAuto := &mutableInstancesNodeGroup{
			TestNodeGroup: base.GetNodeGroup("ng-auto").(*testprovider.TestNodeGroup),
			instances: []cloudprovider.Instance{
				{Id: readyNode.Spec.ProviderID},
				{Id: unreadyZeroStartup.Spec.ProviderID},
				{Id: "unreg-1"},
				{Id: "err-1", Status: sharedStatus},
			},
		}
		base.InsertNodeGroup(ngAuto)
		// Map fake node unreg-1 to ng-auto via AddNode? No: AddNode adds to provider's node-to-group map.
		base.AddNode("ng-auto", FakeNode(cloudprovider.Instance{Id: "unreg-1"}, cloudprovider.FakeNodeUnregistered))

		provider := &hookCloudProvider{
			CloudProvider: base,
			hasInstanceFn: func(n *apiv1.Node) (bool, error) {
				switch n.Name {
				case "ng-nap-del":
					return false, nil
				case "taint-del":
					return false, cloudprovider.ErrNotImplemented
				case "unmanaged-1":
					return false, errors.New("transient rpc error")
				default:
					return true, nil
				}
			},
		}

		timeouts := &stubTimeoutConfig{
			startupByNG:   map[string]time.Duration{"ng-auto": 0, "ng-nap": 10 * time.Minute},
			provisionByNG: map[string]time.Duration{"ng-auto": 5 * time.Minute},
		}
		o := New(
			provider,
			WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
				IsUpcomingNodeGroup: map[string]bool{"ng-upcoming": true},
			}),
			WithTimeoutConfig(timeouts),
			WithDefaultMaxNodeStartupTime(10*time.Minute),
		)

		nodes := []*apiv1.Node{nil, readyNode, unreadyZeroStartup, deletedByProvider, deletedByTaint, unmanagedNotStarted}
		obs1, err := o.Observe(ctx, nodes, now, nil, WithInvalidateCacheForNodeGroups(sets.New("ng-auto")))
		require.NoError(t, err)
		assert.Same(t, obs1, o.Latest())
		assert.Equal(t, 1, obs1.AutoscaledNodeGroupsCount)
		assert.Equal(t, 1, obs1.AutoprovisionedNodeGroupsCount)
		assert.Equal(t, sets.New("ng-upcoming"), obs1.UpcomingNodeGroupIDs)
		assert.Equal(t, map[string]int{"ng-auto": 2, "ng-nap": 1}, obs1.RunningTargetSizes)
		assert.Equal(t, map[string]int{"ng-auto": 2, "ng-nap": 1, "ng-upcoming": 3}, obs1.TargetSizes)
		assert.Equal(t, sets.New("ng-nap-del", "taint-del"), obs1.DeletedNodes)
		assert.Equal(t, []string{"ng-auto-2"}, obs1.PerNodeGroupReadiness["ng-auto"].Unready)
		assert.Equal(t, []string{"unreg-1"}, obs1.PerNodeGroupReadiness["ng-auto"].Unregistered)
		assert.Equal(t, []string{"unmanaged-1"}, obs1.TotalReadiness.NotStarted)

		// Mutating provider's InstanceStatus/ErrorInfo and UnregisteredNodesList output must not corrupt obs1.
		sharedStatus.State = cloudprovider.InstanceDeleting
		sharedErrInfo.ErrorMessage = "mutated"
		unregList := obs1.UnregisteredNodesList()
		require.Len(t, unregList, 1)
		unregList[0].Node.Name = "corrupted"
		assert.Equal(t, "unreg-1", obs1.UnregisteredNodes["unreg-1"].Node.Name)
		assert.Equal(t, cloudprovider.InstanceCreating, obs1.Instances["ng-auto"][3].Status.State)
		assert.Equal(t, "initial message", obs1.Instances["ng-auto"][3].Status.ErrorInfo.ErrorMessage)

		// Loop 2: unreg-1 remains unregistered past 5m provision timeout -> preserved first-seen timestamp makes it LongUnregistered.
		obs2, err := o.Observe(ctx, nodes, now.Add(6*time.Minute))
		require.NoError(t, err)
		assert.Equal(t, now, obs2.UnregisteredNodes["unreg-1"].UnregisteredSince)
		assert.Equal(t, []string{"unreg-1"}, obs2.PerNodeGroupReadiness["ng-auto"].LongUnregistered)
		assert.NotEmpty(t, obs2.PreviousInstances["ng-auto"])

		// Loop 3: unreg-1 disappears; Loop 4: unreg-1 reappears -> timestamp resets to Loop 4 time.
		ngAuto.instances = []cloudprovider.Instance{{Id: readyNode.Spec.ProviderID}, {Id: unreadyZeroStartup.Spec.ProviderID}}
		_, err = o.Observe(ctx, nodes, now.Add(7*time.Minute), WithInvalidateCacheForNodeGroups(sets.New("ng-auto")))
		require.NoError(t, err)
		assert.Empty(t, o.Latest().UnregisteredNodes)

		ngAuto.instances = append(ngAuto.instances, cloudprovider.Instance{Id: "unreg-1"})
		reappearTime := now.Add(8 * time.Minute)
		obs4, err := o.Observe(ctx, nodes, reappearTime, WithInvalidateCacheForNodeGroups(sets.New("ng-auto")))
		require.NoError(t, err)
		assert.Equal(t, reappearTime, obs4.UnregisteredNodes["unreg-1"].UnregisteredSince)
		assert.Equal(t, []string{"unreg-1"}, obs4.PerNodeGroupReadiness["ng-auto"].Unregistered)
	})

	t.Run("nil TimeoutConfig short-circuits unregistered node lookups and uses default startup time", func(t *testing.T) {
		base := testprovider.NewTestCloudProviderBuilder().Build()
		base.AddNodeGroup("ng1", 0, 10, 2)
		regNode := BuildTestNode("ng1-1", 1000, 1000)
		SetNodeReadyState(regNode, false, now.Add(-5*time.Minute))
		regNode.CreationTimestamp = metav1.NewTime(now.Add(-5 * time.Minute))
		base.AddNode("ng1", regNode)
		base.AddNode("ng1", BuildTestNode("ng1-unreg", 1000, 1000))

		var ngForNodeCalls []string
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroupForNode: func(n *apiv1.Node) {
				ngForNodeCalls = append(ngForNodeCalls, n.Name)
			},
		}

		o := New(provider, WithTimeoutConfig(nil), WithDefaultMaxNodeStartupTime(10*time.Minute))
		obs, err := o.Observe(ctx, []*apiv1.Node{regNode}, now)
		require.NoError(t, err)
		// Only the registered node triggered NodeGroupForNode; unregistered node was short-circuited.
		assert.Equal(t, []string{"ng1-1"}, ngForNodeCalls)
		assert.Equal(t, []string{"ng1-1"}, obs.PerNodeGroupReadiness["ng1"].NotStarted)
		assert.Contains(t, obs.UnregisteredNodes, "ng1-unreg")
		assert.Empty(t, obs.TotalReadiness.Unregistered)
		assert.Empty(t, obs.TotalReadiness.LongUnregistered)
	})

	t.Run("RPC failures preserve Latest, unregisteredSince, and lastInstances; partial TargetSize failure continues", func(t *testing.T) {
		base := testprovider.NewTestCloudProviderBuilder().Build()
		base.AddNodeGroup("ng1", 0, 10, 1)
		ng1 := &mutableInstancesNodeGroup{
			TestNodeGroup: base.GetNodeGroup("ng1").(*testprovider.TestNodeGroup),
			instances:     []cloudprovider.Instance{{Id: "unreg-keep"}},
		}
		base.InsertNodeGroup(ng1)
		base.AddNode("ng1", FakeNode(cloudprovider.Instance{Id: "unreg-keep"}, cloudprovider.FakeNodeUnregistered))

		cfgProc := nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 5 * time.Minute})
		o := New(base, WithTimeoutConfig(cfgProc))

		obsInitial, err := o.Observe(ctx, nil, now)
		require.NoError(t, err)
		assert.Same(t, obsInitial, o.Latest())

		// Partial TargetSize failure (ng1 succeeds, broken fails) continues and publishes.
		brokenNG := failingTargetSizeNodeGroup("broken", errors.New("boom"))
		brokenNG.On("Autoprovisioned").Return(false)
		brokenNG.On("Nodes").Return([]cloudprovider.Instance{}, nil)
		base.InsertNodeGroup(brokenNG)

		obsPartial, err := o.Observe(ctx, nil, now.Add(time.Minute))
		require.NoError(t, err)
		assert.Same(t, obsPartial, o.Latest())
		assert.Equal(t, map[string]int{"ng1": 1}, obsPartial.TargetSizes)
		assert.Len(t, obsPartial.RunningNodeGroups, 2)

		// Instance fetch error leaves Latest(), unregisteredSince, and lastInstances intact.
		ng1.nodesErr = errors.New("instances rpc failed")
		o.InvalidateNodeInstancesCacheEntry(ctx, ng1)
		obsInstErr, err := o.Observe(ctx, nil, now.Add(2*time.Minute))
		require.Error(t, err)
		assert.NotNil(t, obsInstErr)
		assert.Same(t, obsPartial, o.Latest())

		// Total TargetSize failure leaves Latest(), unregisteredSince, and lastInstances intact.
		ng1.nodesErr = nil
		base.DeleteNodeGroup("ng1")
		obsTotalErr, err := o.Observe(ctx, nil, now.Add(3*time.Minute))
		require.Error(t, err)
		assert.NotNil(t, obsTotalErr)
		assert.Same(t, obsPartial, o.Latest())

		// Restore ng1 and verify original unregisteredSince from t=now was preserved across both failures.
		base.DeleteNodeGroup("broken")
		base.InsertNodeGroup(ng1)
		obsRecovered, err := o.Observe(ctx, nil, now.Add(6*time.Minute))
		require.NoError(t, err)
		assert.Equal(t, now, obsRecovered.UnregisteredNodes["unreg-keep"].UnregisteredSince)
		assert.Equal(t, []string{"unreg-keep"}, obsRecovered.PerNodeGroupReadiness["ng1"].LongUnregistered)
	})

	t.Run("interleaved RefreshTargetSizes preserves fresher target sizes while Observe updates readiness", func(t *testing.T) {
		base := testprovider.NewTestCloudProviderBuilder().Build()
		base.AddNodeGroup("ng1", 0, 10, 1)
		regNode := BuildTestNode("ng1-1", 1000, 1000)
		SetNodeReadyState(regNode, true, now.Add(-time.Hour))
		base.AddNode("ng1", regNode)

		enteredObserve := make(chan struct{})
		releaseObserve := make(chan struct{})
		var nodeGroupForNodeCount atomic.Int32
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroupForNode: func(_ *apiv1.Node) {
				if nodeGroupForNodeCount.Add(1) == 1 {
					close(enteredObserve)
					<-releaseObserve
				}
			},
		}

		o := New(provider)
		var observeObs *Observation
		var observeErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			observeObs, observeErr = o.Observe(ctx, []*apiv1.Node{regNode}, now)
		}()

		<-enteredObserve
		base.GetNodeGroup("ng1").(*testprovider.TestNodeGroup).SetTargetSize(5)
		refreshObs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"ng1": 5}, refreshObs.TargetSizes)

		close(releaseObserve)
		<-done
		require.NoError(t, observeErr)
		require.NotNil(t, observeObs)
		assert.Equal(t, map[string]int{"ng1": 1}, observeObs.TargetSizes)
		// Latest() keeps fresher target size (5) from RefreshTargetSizes AND fresh readiness from Observe.
		latest := o.Latest()
		assert.Equal(t, map[string]int{"ng1": 5}, latest.TargetSizes)
		assert.Equal(t, []string{"ng1-1"}, latest.TotalReadiness.Ready)
		assert.Equal(t, now, latest.ObservedAt)
	})
}
