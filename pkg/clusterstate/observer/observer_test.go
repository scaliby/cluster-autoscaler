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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	apiv1 "k8s.io/api/core/v1"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

type stubTimeoutConfig struct {
	provision time.Duration
	startup   time.Duration
}

func (s *stubTimeoutConfig) GetMaxNodeProvisionTime(_ context.Context, _ cloudprovider.NodeGroup) (time.Duration, error) {
	return s.provision, nil
}

func (s *stubTimeoutConfig) GetMaxNodeStartupTime(_ context.Context, _ cloudprovider.NodeGroup) (time.Duration, error) {
	return s.startup, nil
}

type stubInstancesCache struct {
	mu               sync.Mutex
	instances        map[string][]cloudprovider.Instance
	invalidatedNGIDs []string
	refreshCalls     int
	startCalls       int
	startInterrupt   chan struct{}
}

func (s *stubInstancesCache) GetCloudProviderNodeInstances(_ context.Context) (map[string][]cloudprovider.Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.instances, nil
}

func (s *stubInstancesCache) InvalidateCacheEntry(_ context.Context, ng cloudprovider.NodeGroup) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.invalidatedNGIDs = append(s.invalidatedNGIDs, ng.Id())
}

func (s *stubInstancesCache) Refresh(_ context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refreshCalls++
}

func (s *stubInstancesCache) Start(interrupt chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startCalls++
	s.startInterrupt = interrupt
}

type lockAssertingNodeGroup struct {
	*testprovider.TestNodeGroup
	assertUnlocked func(op string)
}

func (ng *lockAssertingNodeGroup) TargetSize(ctx context.Context) (int, error) {
	ng.assertUnlocked("TargetSize")
	return ng.TestNodeGroup.TargetSize(ctx)
}

func (ng *lockAssertingNodeGroup) Nodes(ctx context.Context) ([]cloudprovider.Instance, error) {
	ng.assertUnlocked("Nodes")
	return ng.TestNodeGroup.Nodes(ctx)
}

type lockAssertingProvider struct {
	*testprovider.TestCloudProvider
	assertUnlocked func(op string)
}

func (p *lockAssertingProvider) HasInstance(ctx context.Context, node *apiv1.Node) (bool, error) {
	p.assertUnlocked("HasInstance")
	return p.TestCloudProvider.HasInstance(ctx, node)
}

func (p *lockAssertingProvider) NodeGroupForNode(ctx context.Context, node *apiv1.Node) (cloudprovider.NodeGroup, error) {
	p.assertUnlocked("NodeGroupForNode")
	return p.TestCloudProvider.NodeGroupForNode(ctx, node)
}

type lockAssertingTimeoutConfig struct {
	stubTimeoutConfig
	assertUnlocked func(op string)
}

func (c *lockAssertingTimeoutConfig) GetMaxNodeStartupTime(ctx context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	c.assertUnlocked("GetMaxNodeStartupTime")
	return c.stubTimeoutConfig.GetMaxNodeStartupTime(ctx, ng)
}

func (c *lockAssertingTimeoutConfig) GetMaxNodeProvisionTime(ctx context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	c.assertUnlocked("GetMaxNodeProvisionTime")
	return c.stubTimeoutConfig.GetMaxNodeProvisionTime(ctx, ng)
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

func TestObserveHoldsNoLockDuringRPCs(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	regNode := BuildTestNode("ng1-reg", 1000, 1000)
	SetNodeReadyState(regNode, true, now.Add(-time.Minute))
	unregNode := BuildTestNode("ng1-unreg", 1000, 1000)

	var o *ClusterObserver
	var mu sync.Mutex
	invoked := make(map[string]int)
	assertUnlocked := func(op string) {
		locked := o.historyMu.TryLock()
		assert.True(t, locked, "expected historyMu to be unlocked during RPC %s", op)
		if locked {
			o.historyMu.Unlock()
		}
		mu.Lock()
		invoked[op]++
		mu.Unlock()
	}

	base := testprovider.NewTestCloudProviderBuilder().Build()
	ng := &lockAssertingNodeGroup{
		TestNodeGroup:  base.BuildNodeGroup("ng1", 0, 10, 2, true, false, "", nil),
		assertUnlocked: assertUnlocked,
	}
	base.InsertNodeGroup(ng)
	base.AddNode("ng1", regNode)
	base.AddNode("ng1", unregNode)

	provider := &lockAssertingProvider{TestCloudProvider: base, assertUnlocked: assertUnlocked}
	timeouts := &lockAssertingTimeoutConfig{
		stubTimeoutConfig: stubTimeoutConfig{provision: 15 * time.Minute, startup: MaxNodeStartupTime},
		assertUnlocked:    assertUnlocked,
	}

	o = New(provider, WithTimeoutConfig(timeouts))
	_, err := o.Observe(ctx, []*apiv1.Node{regNode}, now)
	require.NoError(t, err)

	for _, op := range []string{"TargetSize", "Nodes", "HasInstance", "NodeGroupForNode", "GetMaxNodeStartupTime", "GetMaxNodeProvisionTime"} {
		assert.GreaterOrEqual(t, invoked[op], 1, "expected RPC %s to have been invoked", op)
	}
}

func TestObserveConcurrency(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	n1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(n1, true, now.Add(-time.Minute))
	u1 := BuildTestNode("ng1-2", 1000, 1000)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 2)
	provider.AddNode("ng1", n1)
	provider.AddNode("ng1", u1)

	o := New(provider, WithTimeoutConfig(&stubTimeoutConfig{provision: 15 * time.Minute, startup: MaxNodeStartupTime}))

	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := range 20 {
				snap, err := o.Observe(ctx, []*apiv1.Node{n1}, now.Add(time.Duration(idx*100+j)*time.Second), WithInvalidateCacheForNodeGroups("ng1"))
				assert.NoError(t, err)
				if snap != nil {
					_, _ = snap.AutoscaledNodesCount()
					_ = snap.UnregisteredNodesList()
					_ = snap.CreatedNodesWithErrors()
					_ = snap.AllTargetSizes()
				}
			}
		}(i)
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				snap, err := o.RefreshTargetSizes(ctx)
				assert.NoError(t, err)
				if snap != nil {
					_ = snap.AllTargetSizes()
				}
			}
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 40 {
				if snap := o.Latest(); snap != nil {
					_, _ = snap.AutoscaledNodesCount()
					_ = snap.UnregisteredNodesList()
					_ = snap.CreatedNodesWithErrors()
					_ = snap.AllTargetSizes()
					for range snap.PerNodeGroupReadiness {
					}
					for range snap.Instances {
					}
				}
			}
		}()
	}
	wg.Wait()
}

type pauseRefreshCtxKey struct{}

type blockingTargetSizeNodeGroup struct {
	*testprovider.TestNodeGroup
	enteredRefreshRPC chan struct{}
	releaseRefreshRPC chan struct{}
	refreshTargetSize int
}

func (ng *blockingTargetSizeNodeGroup) TargetSize(ctx context.Context) (int, error) {
	if ctx.Value(pauseRefreshCtxKey{}) != nil {
		close(ng.enteredRefreshRPC)
		<-ng.releaseRefreshRPC
		return ng.refreshTargetSize, nil
	}
	return ng.TestNodeGroup.TargetSize(ctx)
}

func TestRefreshTargetSizesRacingWithObserveDoesNotRollback(t *testing.T) {
	ctx := t.Context()
	t1 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Minute)

	n1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(n1, true, t1.Add(-time.Minute))
	n2 := BuildTestNode("ng1-2", 1000, 1000)
	SetNodeReadyState(n2, true, t2.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	blockingNG := &blockingTargetSizeNodeGroup{
		TestNodeGroup:     provider.BuildNodeGroup("ng1", 0, 10, 1, true, false, "", nil),
		enteredRefreshRPC: make(chan struct{}),
		releaseRefreshRPC: make(chan struct{}),
		refreshTargetSize: 5,
	}
	provider.InsertNodeGroup(blockingNG)
	provider.AddNode("ng1", n1)

	o := New(provider, WithTimeoutConfig(&stubTimeoutConfig{provision: 15 * time.Minute, startup: MaxNodeStartupTime}))
	_, err := o.Observe(ctx, []*apiv1.Node{n1}, t1)
	require.NoError(t, err)

	releaseRefresh := sync.OnceFunc(func() { close(blockingNG.releaseRefreshRPC) })
	t.Cleanup(releaseRefresh)

	refreshDone := make(chan struct{})
	var refreshObs *Observation
	var refreshErr error
	go func() {
		defer close(refreshDone)
		refreshObs, refreshErr = o.RefreshTargetSizes(context.WithValue(ctx, pauseRefreshCtxKey{}, true))
	}()

	select {
	case <-blockingNG.enteredRefreshRPC:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for RefreshTargetSizes RPC")
	}

	// Complete a newer Observe while RefreshTargetSizes is blocked in its RPC.
	provider.AddNode("ng1", n2)
	blockingNG.SetTargetSize(2)
	_, err = o.Observe(ctx, []*apiv1.Node{n1, n2}, t2, WithInvalidateCacheForNodeGroups("ng1"))
	require.NoError(t, err)

	releaseRefresh()
	select {
	case <-refreshDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for RefreshTargetSizes")
	}
	require.NoError(t, refreshErr)

	latest := o.Latest()
	assert.Same(t, refreshObs, latest)
	assert.Equal(t, map[string]int{"ng1": 5}, latest.TargetSizes)
	assert.ElementsMatch(t, []string{"ng1-1", "ng1-2"}, latest.PerNodeGroupReadiness["ng1"].Ready)
	assert.Len(t, latest.Instances["ng1"], 2)
}

func TestSnapshotImmutabilityAndNilSafety(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	// Nil *Observation query methods return empty/zero values without panicking.
	var nilObs *Observation
	cur, target := nilObs.AutoscaledNodesCount()
	assert.Zero(t, cur)
	assert.Zero(t, target)
	assert.Empty(t, nilObs.UnregisteredNodesList())
	assert.Empty(t, nilObs.CreatedNodesWithErrors())
	assert.Empty(t, nilObs.AllTargetSizes())

	// Readiness.Clone isolates all slice fields.
	orig := Readiness{
		Ready: []string{"r"}, Unready: []string{"u"}, Deleted: []string{"d"},
		NotStarted: []string{"ns"}, Suspended: []string{"s"}, Registered: []string{"reg"},
		LongUnregistered: []string{"lu"}, Unregistered: []string{"unreg"},
		ResourceUnready: []string{"ru"}, Time: now,
	}
	cloned := orig.Clone()
	cloned.Ready[0] = "mutated"
	cloned.Registered[0] = "mutated"
	assert.Equal(t, []string{"r"}, orig.Ready)
	assert.Equal(t, []string{"reg"}, orig.Registered)

	// Mutating cached Instance.Status/ErrorInfo or returned UnregisteredNodesList must not affect Observation.
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 2)
	errInfo := &cloudprovider.InstanceErrorInfo{ErrorClass: cloudprovider.OutOfResourcesErrorClass, ErrorCode: "QUOTA", ErrorMessage: "initial"}
	status := &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating, ErrorInfo: errInfo}
	cache := &stubInstancesCache{
		instances: map[string][]cloudprovider.Instance{
			"ng1": {
				{Id: "ng1-err", Status: status},
				{Id: "ng1-unreg"},
			},
		},
	}

	o := New(provider, WithTimeoutConfig(&stubTimeoutConfig{provision: 15 * time.Minute, startup: MaxNodeStartupTime}))
	o.instancesCache = cache

	snap, err := o.Observe(ctx, nil, now)
	require.NoError(t, err)

	status.State = cloudprovider.InstanceDeleting
	errInfo.ErrorMessage = "mutated"
	assert.Equal(t, cloudprovider.InstanceCreating, snap.Instances["ng1"][0].Status.State)
	assert.Equal(t, "initial", snap.Instances["ng1"][0].Status.ErrorInfo.ErrorMessage)

	unreg := snap.UnregisteredNodesList()
	require.Len(t, unreg, 1)
	unreg[0].Node.Name = "mutated"
	assert.Equal(t, "ng1-unreg", snap.UnregisteredNodes["ng1-unreg"].Node.Name)
}

func TestStartStopLifecycleAndZeroValue(t *testing.T) {
	ctx := t.Context()
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 1)

	// Zero-value ClusterObserver does not panic.
	assert.NotPanics(t, func() {
		var zero ClusterObserver
		zero.Start()
		zero.Stop()
		assert.Nil(t, zero.Latest())
		zero.RefreshNodeInstancesCache(ctx)
		zero.InvalidateNodeInstancesCacheEntry(ctx, nil)
		_, err := zero.Observe(ctx, nil, time.Now())
		assert.Error(t, err)
	})

	// Stop before Start skips starting the underlying cache.
	stoppedFirst := &stubInstancesCache{instances: map[string][]cloudprovider.Instance{}}
	oStopped := New(provider)
	oStopped.instancesCache = stoppedFirst
	oStopped.Stop()
	oStopped.Start()
	assert.Zero(t, stoppedFirst.startCalls)

	// Concurrent Start/Stop are idempotent; cache operations delegate.
	cache := &stubInstancesCache{instances: map[string][]cloudprovider.Instance{}}
	o := New(provider)
	o.instancesCache = cache

	const workers = 8
	runConcurrent := func(fn func()) {
		barrier := make(chan struct{})
		var ready, done sync.WaitGroup
		ready.Add(workers)
		done.Add(workers)
		for range workers {
			go func() {
				defer done.Done()
				ready.Done()
				<-barrier
				fn()
			}()
		}
		ready.Wait()
		close(barrier)
		done.Wait()
	}

	runConcurrent(o.Start)
	o.Start()
	assert.Equal(t, 1, cache.startCalls)
	require.NotNil(t, cache.startInterrupt)

	o.RefreshNodeInstancesCache(ctx)
	assert.Equal(t, 1, cache.refreshCalls)
	o.InvalidateNodeInstancesCacheEntry(ctx, provider.GetNodeGroup("ng1"))
	o.InvalidateNodeInstancesCacheEntry(ctx, nil)
	assert.Equal(t, []string{"ng1"}, cache.invalidatedNGIDs)

	assert.NotPanics(t, func() {
		runConcurrent(o.Stop)
		o.Stop()
	})
	select {
	case <-cache.startInterrupt:
	default:
		t.Fatal("expected interrupt channel to be closed after Stop")
	}
}
