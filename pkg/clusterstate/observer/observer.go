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
	"sync"
	"sync/atomic"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	klog "k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

// TimeoutConfigGetter retrieves node startup and provision timeouts for a node group.
type TimeoutConfigGetter interface {
	GetMaxNodeStartupTime(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (time.Duration, error)
	GetMaxNodeProvisionTime(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (time.Duration, error)
}

// Option configures a ClusterObserver.
type Option func(*ClusterObserver)

// WithAsyncNodeGroupStateChecker sets the checker used to distinguish
// asynchronously created upcoming node groups from running node groups.
// Passing nil keeps the existing checker (default no-op checker).
func WithAsyncNodeGroupStateChecker(checker asyncnodegroups.AsyncNodeGroupStateChecker) Option {
	return func(o *ClusterObserver) {
		if checker != nil {
			o.asyncChecker = checker
		}
	}
}

// WithTimeoutConfig sets the timeout configuration getter used to determine per-node-group
// startup and provision timeouts. If unset or nil, registered nodes use the default startup
// timeout and unregistered nodes are not classified into Unregistered/LongUnregistered readiness.
func WithTimeoutConfig(getter TimeoutConfigGetter) Option {
	return func(o *ClusterObserver) {
		o.timeoutConfig = getter
	}
}

// WithDefaultMaxNodeStartupTime sets the default maximum time from node registration to
// readiness used when a node is unmanaged, its node group options cannot be read, or no
// TimeoutConfigGetter is configured. If unset (<= 0), MaxNodeStartupTime (15m) is used.
func WithDefaultMaxNodeStartupTime(d time.Duration) Option {
	return func(o *ClusterObserver) {
		o.defaultMaxNodeStartupTime = d
	}
}

type observeOptions struct {
	invalidateCacheForNodeGroups sets.Set[string]
}

// ObserveOption configures a single Observe call.
type ObserveOption func(*observeOptions)

// WithInvalidateCacheForNodeGroups requests targeted cache invalidation for the given
// running node group IDs before fetching cloud provider node instances.
func WithInvalidateCacheForNodeGroups(ids sets.Set[string]) ObserveOption {
	return func(o *observeOptions) {
		o.invalidateCacheForNodeGroups = ids
	}
}

// ClusterObserver produces immutable Observation snapshots of cluster and cloud provider state.
// All cloud provider RPCs run without holding any lock.
type ClusterObserver struct {
	cloudProvider             cloudprovider.CloudProvider
	asyncChecker              asyncnodegroups.AsyncNodeGroupStateChecker
	timeoutConfig             TimeoutConfigGetter
	defaultMaxNodeStartupTime time.Duration
	instancesCache            *utils.CloudProviderNodeInstancesCache

	lifecycleMu sync.Mutex
	started     bool
	stopped     bool
	interrupt   chan struct{}

	historyMu          sync.Mutex
	nextSeq            uint64
	publishedTargetSeq uint64
	publishedFullSeq   uint64
	unregisteredSince  map[string]time.Time
	lastInstances      map[string][]cloudprovider.Instance
	latest             atomic.Pointer[Observation]
}

// New creates a new ClusterObserver for the given cloudProvider and options.
func New(cloudProvider cloudprovider.CloudProvider, opts ...Option) *ClusterObserver {
	o := &ClusterObserver{
		cloudProvider:     cloudProvider,
		asyncChecker:      asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker(),
		interrupt:         make(chan struct{}),
		unregisteredSince: make(map[string]time.Time),
		lastInstances:     make(map[string][]cloudprovider.Instance),
	}
	if cloudProvider != nil {
		o.instancesCache = utils.NewCloudProviderNodeInstancesCache(cloudProvider)
	}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	return o
}

// Start starts background refresh of the cloud provider node instances cache.
// Calling Start multiple times, after Stop, or on a nil/zero-value observer is a no-op.
func (o *ClusterObserver) Start() {
	if o == nil || o.instancesCache == nil {
		return
	}
	o.lifecycleMu.Lock()
	defer o.lifecycleMu.Unlock()
	if o.started || o.stopped {
		return
	}
	o.started = true
	o.instancesCache.Start(o.interrupt)
}

// Stop stops background refresh of the cloud provider node instances cache.
// Calling Stop multiple times, before Start, or on a nil/zero-value observer is safe.
func (o *ClusterObserver) Stop() {
	if o == nil {
		return
	}
	o.lifecycleMu.Lock()
	defer o.lifecycleMu.Unlock()
	if o.stopped {
		return
	}
	o.stopped = true
	if o.interrupt != nil {
		close(o.interrupt)
	}
}

// RefreshNodeInstancesCache refreshes the cloud provider node instances cache.
func (o *ClusterObserver) RefreshNodeInstancesCache(ctx context.Context) {
	if o == nil || o.instancesCache == nil {
		return
	}
	o.instancesCache.Refresh(ctx)
}

// InvalidateNodeInstancesCacheEntry removes a node group from the cloud provider
// node instances cache.
func (o *ClusterObserver) InvalidateNodeInstancesCacheEntry(ctx context.Context, nodeGroup cloudprovider.NodeGroup) {
	if o == nil || o.instancesCache == nil || nodeGroup == nil {
		return
	}
	o.instancesCache.InvalidateCacheEntry(ctx, nodeGroup)
}

// Latest returns the most recently published Observation, or nil if no observation
// has been published yet. Safe to call lock-free from any goroutine.
func (o *ClusterObserver) Latest() *Observation {
	if o == nil {
		return nil
	}
	return o.latest.Load()
}

func (o *ClusterObserver) reserveSeq() uint64 {
	o.historyMu.Lock()
	defer o.historyMu.Unlock()
	o.nextSeq++
	return o.nextSeq
}

// RefreshTargetSizes fetches node group membership and target sizes from the cloud provider
// without holding any lock and returns a new immutable Observation.
// If TargetSize() fails for a node group, that group is skipped so healthy groups can
// still be autoscaled. Even if some or all TargetSize calls fail, the partial Observation
// is returned alongside the joined error.
// If a newer observation was already published before this call completes, Latest() is
// not overwritten by the stale refresh.
func (o *ClusterObserver) RefreshTargetSizes(ctx context.Context) (*Observation, error) {
	logger := klog.FromContext(ctx)
	seq := o.reserveSeq()
	all := o.cloudProvider.NodeGroups(ctx)
	obs := &Observation{
		RunningNodeGroups:    make([]cloudprovider.NodeGroup, 0, len(all)),
		UpcomingNodeGroupIDs: sets.New[string](),
		TargetSizes:          make(map[string]int, len(all)),
		RunningTargetSizes:   make(map[string]int, len(all)),
	}
	var errs []error

	for _, ng := range all {
		id := ng.Id()
		isUpcoming := o.asyncChecker.IsUpcoming(ng)
		if isUpcoming {
			obs.UpcomingNodeGroupIDs.Insert(id)
		} else {
			obs.RunningNodeGroups = append(obs.RunningNodeGroups, ng)
		}

		size, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Info("Failed to get target size for node group", "nodeGroup", id, "err", err)
			errs = append(errs, fmt.Errorf("node group %s: %w", id, err))
			continue
		}
		obs.TargetSizes[id] = size
		if !isUpcoming {
			obs.RunningTargetSizes[id] = size
		}
	}

	o.historyMu.Lock()
	if prev := o.latest.Load(); prev != nil {
		obs.AutoscaledNodeGroupsCount = prev.AutoscaledNodeGroupsCount
		obs.AutoprovisionedNodeGroupsCount = prev.AutoprovisionedNodeGroupsCount
		obs.TotalReadiness = prev.TotalReadiness
		obs.PerNodeGroupReadiness = prev.PerNodeGroupReadiness
		obs.UnregisteredNodes = prev.UnregisteredNodes
		obs.DeletedNodes = prev.DeletedNodes
		obs.Instances = prev.Instances
		obs.PreviousInstances = prev.PreviousInstances
		obs.ObservedAt = prev.ObservedAt
	}
	if seq >= o.publishedTargetSeq {
		o.publishedTargetSeq = seq
		o.latest.Store(obs)
	}
	o.historyMu.Unlock()

	return obs, errors.Join(errs...)
}

// Observe performs a full cluster and cloud provider observation without holding any lock
// during RPCs, and publishes an immutable Observation to Latest().
//
// If TargetSize fails for some node groups while at least one succeeds, the failed groups
// are omitted from TargetSizes/RunningTargetSizes (while remaining in RunningNodeGroups)
// and Observe continues. If TargetSize fails for all node groups, or if fetching cloud
// provider node instances fails, Observe returns the partial Observation and error without
// mutating internal history (unregistered timestamps, previous instances) or Latest().
func (o *ClusterObserver) Observe(ctx context.Context, nodes []*apiv1.Node, currentTime time.Time, opts ...ObserveOption) (*Observation, error) {
	if o == nil || o.cloudProvider == nil {
		return nil, errors.New("cloud provider is nil")
	}
	var callOpts observeOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&callOpts)
		}
	}

	logger := klog.FromContext(ctx)
	seq := o.reserveSeq()

	all := o.cloudProvider.NodeGroups(ctx)
	allGroupIDs := sets.New[string]()
	obs := &Observation{
		RunningNodeGroups:    make([]cloudprovider.NodeGroup, 0, len(all)),
		UpcomingNodeGroupIDs: sets.New[string](),
		TargetSizes:          make(map[string]int, len(all)),
		RunningTargetSizes:   make(map[string]int, len(all)),
		ObservedAt:           currentTime,
	}

	var targetSizeErrs []error
	for _, ng := range all {
		id := ng.Id()
		allGroupIDs.Insert(id)
		isUpcoming := o.asyncChecker.IsUpcoming(ng)
		if isUpcoming {
			obs.UpcomingNodeGroupIDs.Insert(id)
		} else {
			obs.RunningNodeGroups = append(obs.RunningNodeGroups, ng)
			if ng.Autoprovisioned(ctx) {
				obs.AutoprovisionedNodeGroupsCount++
			} else {
				obs.AutoscaledNodeGroupsCount++
			}
		}

		size, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Info("Failed to get target size for node group", "nodeGroup", id, "err", err)
			targetSizeErrs = append(targetSizeErrs, fmt.Errorf("node group %s: %w", id, err))
			continue
		}
		obs.TargetSizes[id] = size
		if !isUpcoming {
			obs.RunningTargetSizes[id] = size
		}
	}

	if len(targetSizeErrs) > 0 {
		targetSizeErr := errors.Join(targetSizeErrs...)
		logger.Info("Failed to get target sizes for some node groups", "err", targetSizeErr)
		if len(obs.TargetSizes) == 0 {
			return obs, targetSizeErr
		}
	}

	if len(callOpts.invalidateCacheForNodeGroups) > 0 && o.instancesCache != nil {
		for _, ng := range obs.RunningNodeGroups {
			if callOpts.invalidateCacheForNodeGroups.Has(ng.Id()) {
				o.instancesCache.InvalidateCacheEntry(ctx, ng)
			}
		}
	}

	rawInstances, err := o.instancesCache.GetCloudProviderNodeInstancesForGroups(ctx, obs.RunningNodeGroups)
	if err != nil {
		return obs, err
	}
	currentInstances := deepCloneInstancesMap(rawInstances)

	deletedNodes := o.findDeletedNodes(ctx, nodes)
	notRegistered := findNotRegisteredNodes(nodes, currentInstances, currentTime)

	o.historyMu.Lock()
	prevUnregSince := make(map[string]time.Time, len(o.unregisteredSince))
	for name, since := range o.unregisteredSince {
		prevUnregSince[name] = since
	}
	o.historyMu.Unlock()

	unregisteredNodes := make(map[string]UnregisteredNode, len(notRegistered))
	nextUnregSince := make(map[string]time.Time, len(notRegistered))
	for _, u := range notRegistered {
		if prevSince, found := prevUnregSince[u.Node.Name]; found {
			u.UnregisteredSince = prevSince
		}
		unregisteredNodes[u.Node.Name] = u
		nextUnregSince[u.Node.Name] = u.UnregisteredSince
	}

	readinessInput := o.resolveReadinessInputs(ctx, nodes, unregisteredNodes, deletedNodes, currentTime)
	perNodeGroup, total := classifyNodes(ctx, readinessInput)

	obs.PerNodeGroupReadiness = perNodeGroup
	obs.TotalReadiness = total
	obs.UnregisteredNodes = unregisteredNodes
	obs.DeletedNodes = deletedNodes

	o.historyMu.Lock()
	obs.PreviousInstances = o.lastInstances
	obs.Instances = currentInstances
	nextLast := make(map[string][]cloudprovider.Instance, len(currentInstances))
	for id, insts := range o.lastInstances {
		if allGroupIDs.Has(id) {
			nextLast[id] = insts
		}
	}
	for id, insts := range currentInstances {
		nextLast[id] = insts
	}
	o.lastInstances = nextLast
	o.unregisteredSince = nextUnregSince

	if seq >= o.publishedTargetSeq {
		o.publishedTargetSeq = seq
		o.publishedFullSeq = seq
		o.latest.Store(obs)
	} else if seq >= o.publishedFullSeq {
		o.publishedFullSeq = seq
		published := *obs
		if prev := o.latest.Load(); prev != nil {
			published.RunningNodeGroups = prev.RunningNodeGroups
			published.UpcomingNodeGroupIDs = prev.UpcomingNodeGroupIDs
			published.TargetSizes = prev.TargetSizes
			published.RunningTargetSizes = prev.RunningTargetSizes
		}
		o.latest.Store(&published)
	}
	o.historyMu.Unlock()

	return obs, nil
}

func (o *ClusterObserver) findDeletedNodes(ctx context.Context, allNodes []*apiv1.Node) sets.Set[string] {
	deleted := sets.New[string]()
	for _, node := range allNodes {
		if node == nil {
			continue
		}
		if !o.hasCloudProviderInstance(ctx, node) {
			deleted.Insert(node.Name)
		}
	}
	return deleted
}

func (o *ClusterObserver) hasCloudProviderInstance(ctx context.Context, node *apiv1.Node) bool {
	logger := klog.FromContext(ctx)
	exists, err := o.cloudProvider.HasInstance(ctx, node)
	if err == nil {
		return exists
	}
	if !errors.Is(err, cloudprovider.ErrNotImplemented) {
		logger.Info("Failed to check cloud provider has instance", "nodeName", node.Name, "err", err)
	}
	return !taints.HasToBeDeletedTaint(node)
}

func (o *ClusterObserver) resolveReadinessInputs(
	ctx context.Context,
	nodes []*apiv1.Node,
	unregisteredNodes map[string]UnregisteredNode,
	deletedNodes sets.Set[string],
	currentTime time.Time,
) nodeReadinessInput {
	logger := klog.FromContext(ctx)
	nodeGroupIDByNodeName := make(map[string]string, len(nodes))
	maxNodeStartupTime := make(map[string]time.Duration)
	startupLookupDone := sets.New[string]()

	for _, node := range nodes {
		if node == nil {
			continue
		}
		nodeGroup, errNg := o.cloudProvider.NodeGroupForNode(ctx, node)
		if errNg != nil {
			logger.Info("Failed to get nodegroup for node", "nodeName", node.Name, "err", errNg)
			continue
		}
		if nodeGroup == nil {
			continue
		}
		ngID := nodeGroup.Id()
		nodeGroupIDByNodeName[node.Name] = ngID
		if o.timeoutConfig != nil && !startupLookupDone.Has(ngID) {
			startupLookupDone.Insert(ngID)
			if startupTime, err := o.timeoutConfig.GetMaxNodeStartupTime(ctx, nodeGroup); err == nil {
				maxNodeStartupTime[ngID] = startupTime
			}
		}
	}

	unregGroupIDByName := make(map[string]string, len(unregisteredNodes))
	maxNodeProvisionTime := make(map[string]time.Duration)
	if o.timeoutConfig == nil {
		if len(unregisteredNodes) > 0 {
			logger.Info("Skipping unregistered node readiness classification: timeoutConfig is nil", "unregisteredCount", len(unregisteredNodes))
		}
	} else {
		provisionLookupDone := sets.New[string]()
		for _, unregistered := range unregisteredNodes {
			if unregistered.Node == nil {
				continue
			}
			nodeGroup, errNg := o.cloudProvider.NodeGroupForNode(ctx, unregistered.Node)
			if errNg != nil {
				logger.Info("Failed to get nodegroup for node", "nodeName", unregistered.Node.Name, "err", errNg)
				continue
			}
			if nodeGroup == nil {
				logger.Info("Nodegroup is nil for node", "nodeName", unregistered.Node.Name)
				continue
			}
			ngID := nodeGroup.Id()
			if !provisionLookupDone.Has(ngID) {
				provisionLookupDone.Insert(ngID)
				if provisionTime, err := o.timeoutConfig.GetMaxNodeProvisionTime(ctx, nodeGroup); err != nil {
					logger.Info("Failed to get maxNodeProvisionTime for node in node group", "nodeName", unregistered.Node.Name, "nodeGroupId", ngID, "err", err)
				} else {
					maxNodeProvisionTime[ngID] = provisionTime
				}
			}
			if _, ok := maxNodeProvisionTime[ngID]; ok {
				unregGroupIDByName[unregistered.Node.Name] = ngID
			}
		}
	}

	return nodeReadinessInput{
		nodes:                     nodes,
		unregisteredNodes:         unregisteredNodes,
		deletedNodes:              deletedNodes,
		defaultMaxNodeStartupTime: o.defaultMaxNodeStartupTime,
		now:                       currentTime,
		nodeGroupIDByNodeName:     nodeGroupIDByNodeName,
		maxNodeStartupTime:        maxNodeStartupTime,
		unregGroupIDByName:        unregGroupIDByName,
		maxNodeProvisionTime:      maxNodeProvisionTime,
	}
}

func deepCloneInstancesMap(src map[string][]cloudprovider.Instance) map[string][]cloudprovider.Instance {
	dst := make(map[string][]cloudprovider.Instance, len(src))
	for ngID, instances := range src {
		if instances == nil {
			dst[ngID] = nil
			continue
		}
		cloned := make([]cloudprovider.Instance, len(instances))
		for i, inst := range instances {
			if inst.Status != nil {
				statusCopy := *inst.Status
				if statusCopy.ErrorInfo != nil {
					errCopy := *statusCopy.ErrorInfo
					statusCopy.ErrorInfo = &errCopy
				}
				inst.Status = &statusCopy
			}
			cloned[i] = inst
		}
		dst[ngID] = cloned
	}
	return dst
}
