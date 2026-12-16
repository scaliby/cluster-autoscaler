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
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	klog "k8s.io/klog/v2"
)

type nodeInstancesCache interface {
	GetCloudProviderNodeInstances(ctx context.Context) (map[string][]cloudprovider.Instance, error)
	InvalidateCacheEntry(ctx context.Context, nodeGroup cloudprovider.NodeGroup)
	Refresh(ctx context.Context)
	Start(interrupt chan struct{})
}

var _ nodeInstancesCache = (*utils.CloudProviderNodeInstancesCache)(nil)

type observerOptions struct {
	asyncChecker asyncnodegroups.AsyncNodeGroupStateChecker
}

// Option configures optional dependencies of ClusterObserver.
type Option func(*observerOptions)

// WithAsyncNodeGroupStateChecker sets the checker used to distinguish
// asynchronously-creating (upcoming) node groups from running node groups.
// Passing nil falls back to the default no-op checker.
func WithAsyncNodeGroupStateChecker(checker asyncnodegroups.AsyncNodeGroupStateChecker) Option {
	return func(o *observerOptions) {
		o.asyncChecker = checker
	}
}

type observeOptions struct {
	invalidateCacheForNodeGroups sets.Set[string]
}

// ObserveOption configures a single call to ClusterObserver.Observe.
type ObserveOption func(*observeOptions)

// WithInvalidateCacheForNodeGroups invalidates the node instances cache entries for the
// specified running node group IDs before querying instances. Passing this option multiple
// times accumulates all specified node group IDs into the invalidation set.
func WithInvalidateCacheForNodeGroups(nodeGroupIDs ...string) ObserveOption {
	return func(o *observeOptions) {
		if len(nodeGroupIDs) == 0 {
			return
		}
		if o.invalidateCacheForNodeGroups == nil {
			o.invalidateCacheForNodeGroups = sets.New[string]()
		}
		o.invalidateCacheForNodeGroups.Insert(nodeGroupIDs...)
	}
}

// ClusterObserver produces immutable Observation snapshots of cluster and cloud provider state.
// All cloud provider RPCs run without holding any lock, and Latest() is lock-free and safe for
// concurrent readers. Writers (Observe and RefreshTargetSizes) are expected to be serialized by
// the caller; concurrent calls remain memory-race-free without holding locks across RPCs.
type ClusterObserver struct {
	cloudProvider  cloudprovider.CloudProvider
	asyncChecker   asyncnodegroups.AsyncNodeGroupStateChecker
	instancesCache nodeInstancesCache

	interrupt chan struct{}
	startOnce sync.Once
	stopOnce  sync.Once

	latest atomic.Pointer[Observation]

	historyMu             sync.Mutex
	unregisteredFirstSeen map[string]time.Time
	previousInstances     map[string][]cloudprovider.Instance
}

// New creates a new ClusterObserver for the given cloudProvider and options.
func New(cloudProvider cloudprovider.CloudProvider, opts ...Option) *ClusterObserver {
	var o observerOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.asyncChecker == nil {
		o.asyncChecker = asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker()
	}
	var instancesCache nodeInstancesCache
	if cloudProvider != nil {
		instancesCache = utils.NewCloudProviderNodeInstancesCache(cloudProvider)
	}
	return &ClusterObserver{
		cloudProvider:         cloudProvider,
		asyncChecker:          o.asyncChecker,
		instancesCache:        instancesCache,
		interrupt:             make(chan struct{}),
		unregisteredFirstSeen: make(map[string]time.Time),
	}
}

// Start starts background components (such as the node instances cache refresher).
// It is safe to call multiple times and concurrently; if Stop was already called, Start is a no-op.
func (o *ClusterObserver) Start() {
	o.startOnce.Do(func() {
		if o.interrupt != nil {
			select {
			case <-o.interrupt:
				return
			default:
			}
		}
		if o.instancesCache != nil {
			o.instancesCache.Start(o.interrupt)
		}
	})
}

// Stop stops background components. It is safe to call multiple times and concurrently.
func (o *ClusterObserver) Stop() {
	o.stopOnce.Do(func() {
		if o.interrupt != nil {
			close(o.interrupt)
		}
	})
}

// Latest returns the most recently published Observation snapshot, or nil if none has been published yet.
func (o *ClusterObserver) Latest() *Observation {
	return o.latest.Load()
}

// RefreshNodeInstancesCache refreshes the underlying cloud provider node instances cache.
func (o *ClusterObserver) RefreshNodeInstancesCache(ctx context.Context) {
	if o.instancesCache != nil {
		o.instancesCache.Refresh(ctx)
	}
}

// InvalidateNodeInstancesCacheEntry removes the cached instances entry for the given node group.
func (o *ClusterObserver) InvalidateNodeInstancesCacheEntry(ctx context.Context, nodeGroup cloudprovider.NodeGroup) {
	if o.instancesCache != nil && nodeGroup != nil {
		o.instancesCache.InvalidateCacheEntry(ctx, nodeGroup)
	}
}

type nodeGroupSnapshot struct {
	running              []cloudprovider.NodeGroup
	targetSizes          map[string]int
	upcomingTargets      map[string]int
	autoscaledCount      int
	autoprovisionedCount int
}

// Observe queries the cloud provider at currentTime, publishing and returning a new immutable Observation snapshot.
// If cloudProvider is nil, TargetSize fails for all node groups, or fetching node instances fails,
// Observe returns an error without modifying the latest snapshot or internal history.
func (o *ClusterObserver) Observe(ctx context.Context, nodes []*apiv1.Node, currentTime time.Time, opts ...ObserveOption) (*Observation, error) {
	if o.cloudProvider == nil {
		return nil, errors.New("cloud provider is nil")
	}
	if o.instancesCache == nil {
		return nil, errors.New("node instances cache is nil")
	}
	logger := klog.FromContext(ctx)
	var observeOpts observeOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&observeOpts)
		}
	}

	ngSnap, targetSizeErr := o.collectNodeGroups(ctx, true)
	if targetSizeErr != nil {
		logger.Info("Failed to get target sizes for some node groups", "err", targetSizeErr)
		if len(ngSnap.targetSizes)+len(ngSnap.upcomingTargets) == 0 {
			return nil, targetSizeErr
		}
	}

	instances, err := o.fetchInstances(ctx, ngSnap.running, observeOpts.invalidateCacheForNodeGroups)
	if err != nil {
		return nil, err
	}

	unregisteredNodes := o.resolveUnregisteredNodes(nodes, instances, currentTime)

	obs := &Observation{
		RunningNodeGroups:              ngSnap.running,
		TargetSizes:                    ngSnap.targetSizes,
		upcomingNodeGroupTargetSizes:   ngSnap.upcomingTargets,
		Instances:                      instances,
		UnregisteredNodes:              unregisteredNodes,
		AutoscaledNodeGroupsCount:      ngSnap.autoscaledCount,
		AutoprovisionedNodeGroupsCount: ngSnap.autoprovisionedCount,
	}
	o.commitObservation(obs)
	return obs, nil
}

// RefreshTargetSizes refreshes node group membership and target sizes from the cloud provider
// and publishes a new immutable Observation carrying forward prior snapshot state.
// Even if some or all TargetSize calls fail, the updated Observation is published and the
// joined error is returned.
func (o *ClusterObserver) RefreshTargetSizes(ctx context.Context) (*Observation, error) {
	if o.cloudProvider == nil {
		return nil, errors.New("cloud provider is nil")
	}

	ngSnap, targetSizeErr := o.collectNodeGroups(ctx, false)

	// Linearize read-copy-store against concurrent writers under historyMu (zero RPCs).
	o.historyMu.Lock()
	prev := o.latest.Load()
	var obs *Observation
	if prev != nil {
		obsCopy := *prev
		obsCopy.RunningNodeGroups = ngSnap.running
		obsCopy.TargetSizes = ngSnap.targetSizes
		obsCopy.upcomingNodeGroupTargetSizes = ngSnap.upcomingTargets
		obs = &obsCopy
	} else {
		obs = &Observation{
			RunningNodeGroups:            ngSnap.running,
			TargetSizes:                  ngSnap.targetSizes,
			upcomingNodeGroupTargetSizes: ngSnap.upcomingTargets,
			Instances:                    make(map[string][]cloudprovider.Instance),
			UnregisteredNodes:            make(map[string]UnregisteredNode),
		}
	}
	o.latest.Store(obs)
	o.historyMu.Unlock()
	return obs, targetSizeErr
}

// collectNodeGroups queries node groups and target sizes from the cloud provider without holding any lock.
// When countNodeGroups is true, it also counts autoscaled vs autoprovisioned running node groups.
func (o *ClusterObserver) collectNodeGroups(ctx context.Context, countNodeGroups bool) (nodeGroupSnapshot, error) {
	logger := klog.FromContext(ctx)
	all := slices.Clone(o.cloudProvider.NodeGroups(ctx))
	snap := nodeGroupSnapshot{
		running:         make([]cloudprovider.NodeGroup, 0, len(all)),
		targetSizes:     make(map[string]int, len(all)),
		upcomingTargets: make(map[string]int),
	}
	var targetSizeErrs []error

	for _, ng := range all {
		id := ng.Id()
		isUpcoming := o.asyncChecker.IsUpcoming(ng)
		if !isUpcoming {
			snap.running = append(snap.running, ng)
			if countNodeGroups {
				if ng.Autoprovisioned(ctx) {
					snap.autoprovisionedCount++
				} else {
					snap.autoscaledCount++
				}
			}
		}

		size, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Info("Failed to get target size for node group", "nodeGroup", id, "err", err)
			targetSizeErrs = append(targetSizeErrs, fmt.Errorf("node group %s: %w", id, err))
			continue
		}
		if isUpcoming {
			snap.upcomingTargets[id] = size
		} else {
			snap.targetSizes[id] = size
		}
	}

	return snap, errors.Join(targetSizeErrs...)
}

// fetchInstances invalidates cache entries for requested running node groups and returns a
// deep-cloned snapshot of cloud provider instances without holding any lock.
func (o *ClusterObserver) fetchInstances(ctx context.Context, runningNodeGroups []cloudprovider.NodeGroup, invalidateIDs sets.Set[string]) (map[string][]cloudprovider.Instance, error) {
	if len(invalidateIDs) > 0 {
		for _, ng := range runningNodeGroups {
			if invalidateIDs.Has(ng.Id()) {
				o.instancesCache.InvalidateCacheEntry(ctx, ng)
			}
		}
	}
	rawInstances, err := o.instancesCache.GetCloudProviderNodeInstances(ctx)
	if err != nil {
		return nil, err
	}
	instances := cloneInstancesMap(rawInstances)
	if instances == nil {
		instances = make(map[string][]cloudprovider.Instance)
	}
	return instances, nil
}

// resolveUnregisteredNodes identifies cloud instances that are not yet registered in Kubernetes
// and preserves their UnregisteredSince timestamps from prior observation history.
func (o *ClusterObserver) resolveUnregisteredNodes(nodes []*apiv1.Node, instances map[string][]cloudprovider.Instance, currentTime time.Time) map[string]UnregisteredNode {
	notRegistered := findNotRegisteredNodes(nodes, instances, currentTime)

	o.historyMu.Lock()
	defer o.historyMu.Unlock()
	unregisteredNodes := make(map[string]UnregisteredNode, len(notRegistered))
	for _, u := range notRegistered {
		if prevSince, found := o.unregisteredFirstSeen[u.Node.Name]; found {
			u.UnregisteredSince = prevSince
		}
		unregisteredNodes[u.Node.Name] = u
	}
	return unregisteredNodes
}

// commitObservation linearizes history updates and atomic snapshot publication under historyMu (zero RPCs).
func (o *ClusterObserver) commitObservation(obs *Observation) {
	nextFirstSeen := make(map[string]time.Time, len(obs.UnregisteredNodes))
	for name, u := range obs.UnregisteredNodes {
		nextFirstSeen[name] = u.UnregisteredSince
	}

	o.historyMu.Lock()
	obs.PreviousInstances = o.previousInstances
	o.previousInstances = obs.Instances
	o.unregisteredFirstSeen = nextFirstSeen
	o.latest.Store(obs)
	o.historyMu.Unlock()
}

func findNotRegisteredNodes(allNodes []*apiv1.Node, instances map[string][]cloudprovider.Instance, currentTime time.Time) []UnregisteredNode {
	registered := sets.New[string]()
	for _, node := range allNodes {
		if node == nil {
			continue
		}
		registered.Insert(node.Spec.ProviderID)
	}
	notRegistered := make([]UnregisteredNode, 0)
	for _, ngInstances := range instances {
		for _, instance := range ngInstances {
			if !registered.Has(instance.Id) && expectedToRegister(instance) {
				notRegistered = append(notRegistered, UnregisteredNode{
					Node:              FakeNode(instance, cloudprovider.FakeNodeUnregistered),
					UnregisteredSince: currentTime,
				})
			}
		}
	}
	return notRegistered
}

func expectedToRegister(instance cloudprovider.Instance) bool {
	return instance.Status == nil || (instance.Status.State != cloudprovider.InstanceDeleting && instance.Status.ErrorInfo == nil)
}

func cloneInstancesMap(src map[string][]cloudprovider.Instance) map[string][]cloudprovider.Instance {
	if src == nil {
		return nil
	}
	dst := make(map[string][]cloudprovider.Instance, len(src))
	for k, v := range src {
		cloned := make([]cloudprovider.Instance, len(v))
		for i, inst := range v {
			if inst.Status != nil {
				statusCopy := *inst.Status
				if inst.Status.ErrorInfo != nil {
					errInfoCopy := *inst.Status.ErrorInfo
					statusCopy.ErrorInfo = &errInfoCopy
				}
				inst.Status = &statusCopy
			}
			cloned[i] = inst
		}
		dst[k] = cloned
	}
	return dst
}
