/*
Copyright 2016 The Kubernetes Authors.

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

package clusterstate

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/api"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/observer"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleupfailures"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/observers/nodegroupchange"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupconfig"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	klog "k8s.io/klog/v2"
)

const (
	// MaxNodeStartupTime is the maximum time from the moment the node is registered to the time the node is ready.
	MaxNodeStartupTime = observer.MaxNodeStartupTime
	// maxErrorMessageSize is the maximum size of error messages displayed in config map as the max size of configmap is 1MB.
	maxErrorMessageSize = 500
	// messageTrancated is displayed at the end of a trancated message.
	messageTrancated = "<truncated>"
)

// ScaleUpRequest contains information about the requested node group scale up.
type ScaleUpRequest struct {
	// NodeGroup is the node group to be scaled up.
	NodeGroup cloudprovider.NodeGroup
	// Time is the time when the request was submitted.
	Time time.Time
	// IgnoreUnregisteredBefore is set when the request is first submitted. Nodes first seen before it had already
	// exceeded the max node provision time by then, so they don't belong to the request. Unlike Time, it doesn't
	// change when the request is extended.
	IgnoreUnregisteredBefore time.Time
	// ExpectedAddTime is the time at which the request should be fulfilled.
	ExpectedAddTime time.Time
	// How much the node group is increased.
	Increase int
	// obsSeq records csr.obsSeq when this request was created or increased (delta > 0),
	// allowing updateAcceptableRanges to detect scale-ups registered concurrently with an observation.
	obsSeq uint64
}

// ScaleDownRequest contains information about the requested node deletion.
//
// Deprecated: ScaleDownRequest is no longer used by ClusterStateRegistry and
// will be removed in a future release.
type ScaleDownRequest struct {
	// NodeName is the name of the node to be deleted.
	NodeName string
	// NodeGroup is the node group of the deleted node.
	NodeGroup cloudprovider.NodeGroup
	// Time is the time when the node deletion was requested.
	Time time.Time
	// ExpectedDeleteTime is the time when the node is expected to be deleted.
	ExpectedDeleteTime time.Time
}

// ClusterStateRegistryConfig contains configuration information for ClusterStateRegistry.
type ClusterStateRegistryConfig struct {
	// Maximum percentage of unready nodes in total, if the number of unready nodes is higher than OkTotalUnreadyCount.
	MaxTotalUnreadyPercentage float64
	// Minimum number of nodes that must be unready for MaxTotalUnreadyPercentage to apply.
	// This is to ensure that in very small clusters (e.g. 2 nodes) a single node's failure doesn't disable autoscaling.
	OkTotalUnreadyCount int
	// MaxNodeStartupTime is the default maximum time from node registration to readiness
	// used when a node does not belong to any node group or its node group options cannot be read.
	// If unset (<= 0), the package MaxNodeStartupTime constant (15m) is used.
	MaxNodeStartupTime time.Duration
}

// IncorrectNodeGroupSize contains information about how much the current size of the node group
// differs from the expected size. Prolonged, stable mismatch is an indication of quota
// or startup issues.
type IncorrectNodeGroupSize struct {
	// ExpectedSize is the size of the node group measured on the cloud provider side.
	ExpectedSize int
	// CurrentSize is the size of the node group measured on the kubernetes side.
	CurrentSize int
	// FirstObserved is the time when the given difference occurred, or the time of the last failed
	// attempt to fix it (see ResetIncorrectNodeGroupSizeObservation). The size is only fixed once
	// the node group's max node provision time has elapsed since this time.
	FirstObserved time.Time
}

// UnregisteredNode contains information about nodes that are present on the cluster provider side
// but failed to register in Kubernetes.
type UnregisteredNode = observer.UnregisteredNode

// TemplateNodeInfoRegistry is an interface for getting template node infos.
type TemplateNodeInfoRegistry interface {
	GetNodeInfo(id string) (*framework.NodeInfo, bool)
}

// ClusterStateRegistry is a structure to keep track the current state of the cluster.
type ClusterStateRegistry struct {
	sync.Mutex
	config                     ClusterStateRegistryConfig
	observer                   *observer.ClusterObserver
	obsSeq                     uint64
	scaleUpRequests            map[string]*ScaleUpRequest // nodeGroupName -> ScaleUpRequest
	cloudProvider              cloudprovider.CloudProvider
	acceptableRanges           map[string]acceptableRange
	unknownTargetSizes         map[string]bool  // Running or upcoming/concurrent node groups whose target size wasn't observed in the last update.
	unobservedScaleUps         sets.Set[string] // Running node groups whose scale-up was registered concurrently with the last observation.
	incorrectNodeGroupSizes    map[string]IncorrectNodeGroupSize
	candidatesForScaleDown     map[string][]string
	lastStatus                 *api.ClusterAutoscalerStatus
	lastScaleDownUpdateTime    time.Time
	logRecorder                *utils.LogEventRecorder
	nodeGroupConfigProcessor   nodegroupconfig.NodeGroupConfigProcessor
	asyncNodeGroupStateChecker asyncnodegroups.AsyncNodeGroupStateChecker

	templateNodeInfoRegistry TemplateNodeInfoRegistry
	backoff                  backoff.Backoff
	// scaleUpFailures contains information about scale-up failures for each node group. It should be
	// cleared periodically to avoid unnecessary accumulation.
	scaleUpFailures *scaleupfailures.Registry

	// scaleStateNotifier has a dual role for ClusterStateRegistry:
	// 1. Consumer: consumes events from CSR and broadcasts them to other registered observers (e.g., metrics).
	// 2. Publisher: CSR registers as an observer of scaleStateNotifier to receive events from other producers (e.g., failed scale up events from scale up execution).
	scaleStateNotifier *nodegroupchange.NodeGroupChangeObserversList
}

// NodeGroupScalingSafety contains information about the safety of the node group to scale up/down.
type NodeGroupScalingSafety struct {
	SafeToScale   bool
	Healthy       bool
	BackoffStatus backoff.Status
}

type options struct {
	config                     ClusterStateRegistryConfig
	clusterObserver            *observer.ClusterObserver
	asyncNodeGroupStateChecker asyncnodegroups.AsyncNodeGroupStateChecker
	scaleUpFailures            *scaleupfailures.Registry
	scaleStateNotifier         *nodegroupchange.NodeGroupChangeObserversList
}

// Option is a function that configures the options struct.
type Option func(*options)

// WithConfig sets the config for the ClusterStateRegistry.
func WithConfig(config ClusterStateRegistryConfig) Option {
	return func(o *options) {
		o.config = config
	}
}

// WithClusterObserver configures ClusterStateRegistry to use a caller-provided ClusterObserver
// instead of constructing a private one. When a non-nil observer is provided, the caller is
// responsible for configuring it with matching cloudProvider, asyncNodeGroupStateChecker,
// timeout configuration, and default MaxNodeStartupTime (observer-specific options passed to
// NewClusterStateRegistry are not re-applied to the injected observer). Passing nil falls back
// to constructing an internal ClusterObserver.
func WithClusterObserver(obs *observer.ClusterObserver) Option {
	return func(o *options) {
		if obs != nil {
			o.clusterObserver = obs
		}
	}
}

// WithAsyncNodeGroupStateChecker sets the async node group state checker for the ClusterStateRegistry.
func WithAsyncNodeGroupStateChecker(checker asyncnodegroups.AsyncNodeGroupStateChecker) Option {
	return func(o *options) {
		o.asyncNodeGroupStateChecker = checker
	}
}

// WithScaleStateNotifier sets the scale state notifier for the ClusterStateRegistry.
func WithScaleStateNotifier(notifier *nodegroupchange.NodeGroupChangeObserversList) Option {
	return func(o *options) {
		o.scaleStateNotifier = notifier
	}
}

// WithScaleUpFailuresRegistry sets the scale up failures registry for the ClusterStateRegistry.
func WithScaleUpFailuresRegistry(r *scaleupfailures.Registry) Option {
	return func(o *options) {
		o.scaleUpFailures = r
	}
}

// NewClusterStateRegistry creates new ClusterStateRegistry.
func NewClusterStateRegistry(cloudProvider cloudprovider.CloudProvider, logRecorder *utils.LogEventRecorder, backoff backoff.Backoff, nodeGroupConfigProcessor nodegroupconfig.NodeGroupConfigProcessor, templateNodeInfoRegistry TemplateNodeInfoRegistry, opts ...Option) *ClusterStateRegistry {
	registryOpts := options{
		config:                     ClusterStateRegistryConfig{},
		asyncNodeGroupStateChecker: asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker(),
		scaleUpFailures:            scaleupfailures.NewRegistry(),
		scaleStateNotifier:         nodegroupchange.NewNodeGroupChangeObserversList(),
	}

	// Apply the provided options.
	for _, opt := range opts {
		opt(&registryOpts)
	}

	obs := registryOpts.clusterObserver
	if obs == nil {
		obsOpts := []observer.Option{
			observer.WithAsyncNodeGroupStateChecker(registryOpts.asyncNodeGroupStateChecker),
		}
		if nodeGroupConfigProcessor != nil {
			obsOpts = append(obsOpts, observer.WithTimeoutConfig(nodeGroupConfigProcessor))
		}
		if registryOpts.config.MaxNodeStartupTime > 0 {
			obsOpts = append(obsOpts, observer.WithDefaultMaxNodeStartupTime(registryOpts.config.MaxNodeStartupTime))
		}
		obs = observer.New(cloudProvider, obsOpts...)
	}

	return &ClusterStateRegistry{
		observer:                   obs,
		scaleUpRequests:            make(map[string]*ScaleUpRequest),
		templateNodeInfoRegistry:   templateNodeInfoRegistry,
		cloudProvider:              cloudProvider,
		config:                     registryOpts.config,
		acceptableRanges:           make(map[string]acceptableRange),
		unobservedScaleUps:         sets.New[string](),
		incorrectNodeGroupSizes:    make(map[string]IncorrectNodeGroupSize),
		candidatesForScaleDown:     make(map[string][]string),
		backoff:                    backoff,
		lastStatus:                 utils.EmptyClusterAutoscalerStatus(),
		logRecorder:                logRecorder,
		scaleUpFailures:            registryOpts.scaleUpFailures,
		nodeGroupConfigProcessor:   nodeGroupConfigProcessor,
		asyncNodeGroupStateChecker: registryOpts.asyncNodeGroupStateChecker,
		scaleStateNotifier:         registryOpts.scaleStateNotifier,
	}
}

// NewNotifiedClusterStateRegistry creates a new ClusterStateRegistry and registers it with scaleStateNotifier.
// This registers the newly created ClusterStateRegistry as new NodeGroupChangeObserver to scaleStateNotifier,
// enabling it to receive notifications about scale-up events (e.g., failed scale-ups).
func NewNotifiedClusterStateRegistry(cloudProvider cloudprovider.CloudProvider, logRecorder *utils.LogEventRecorder, backoff backoff.Backoff, nodeGroupConfigProcessor nodegroupconfig.NodeGroupConfigProcessor, templateNodeInfoRegistry TemplateNodeInfoRegistry, opts ...Option) *ClusterStateRegistry {
	csr := NewClusterStateRegistry(cloudProvider, logRecorder, backoff, nodeGroupConfigProcessor, templateNodeInfoRegistry, opts...)
	csr.scaleStateNotifier.Register(csr)
	return csr
}

// Start starts components running in background.
func (csr *ClusterStateRegistry) Start() {
	if csr.observer != nil {
		csr.observer.Start()
	}
}

// Stop stops components running in background.
func (csr *ClusterStateRegistry) Stop() {
	if csr.observer != nil {
		csr.observer.Stop()
	}
}

func (csr *ClusterStateRegistry) latestObservation() *observer.Observation {
	if csr.observer == nil {
		return nil
	}
	return csr.observer.Latest()
}

// RegisterScaleUp registers scale-up for give node group
func (csr *ClusterStateRegistry) RegisterScaleUp(ctx context.Context, nodeGroup cloudprovider.NodeGroup, delta int, currentTime time.Time) {
	logger := klog.FromContext(ctx)
	maxNodeProvisionTime, err := csr.MaxNodeProvisionTime(ctx, nodeGroup)
	if err != nil {
		logger.Info("Couldn't update scale up request: failed to get maxNodeProvisionTime for node group", "nodeGroupId", nodeGroup.Id(), "err", err)
		return
	}
	csr.Lock()
	defer csr.Unlock()
	csr.registerOrUpdateScaleUpLocked(nodeGroup, delta, currentTime, maxNodeProvisionTime)
}

// MaxNodeProvisionTime returns MaxNodeProvisionTime value that should be used for the given NodeGroup.
// TODO(BigDarkClown): remove this method entirely, it is a redundant wrapper
func (csr *ClusterStateRegistry) MaxNodeProvisionTime(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (time.Duration, error) {
	return csr.nodeGroupConfigProcessor.GetMaxNodeProvisionTime(ctx, nodeGroup)
}

// NodeGroupScaleUpTime returns the start time of the most recent scale-up request for the given node group.
// NOTE: Don't remove. This is used by providers who import CA as a framework/library.
func (csr *ClusterStateRegistry) NodeGroupScaleUpTime(nodeGroup cloudprovider.NodeGroup) (time.Time, error) {
	if nodeGroup == nil {
		return time.Time{}, fmt.Errorf("failed to find scaleUpRequest for node group: unexpected node group passed")
	}
	id := nodeGroup.Id()
	csr.Lock()
	defer csr.Unlock()
	scaleUpRequest, found := csr.scaleUpRequests[id]
	if !found {
		return time.Time{}, fmt.Errorf("failed to find scaleUpRequest for node group: %s", id)
	}
	return scaleUpRequest.Time, nil
}

func (csr *ClusterStateRegistry) registerOrUpdateScaleUpLocked(nodeGroup cloudprovider.NodeGroup, delta int, currentTime time.Time, maxNodeProvisionTime time.Duration) {
	scaleUpRequest, found := csr.scaleUpRequests[nodeGroup.Id()]
	if !found && delta > 0 {
		scaleUpRequest = &ScaleUpRequest{
			NodeGroup:                nodeGroup,
			Increase:                 delta,
			Time:                     currentTime,
			ExpectedAddTime:          currentTime.Add(maxNodeProvisionTime),
			IgnoreUnregisteredBefore: currentTime.Add(-maxNodeProvisionTime),
			obsSeq:                   csr.obsSeq,
		}
		csr.scaleUpRequests[nodeGroup.Id()] = scaleUpRequest
		return
	}

	if !found {
		// delta <=0
		return
	}

	// update the old request
	if scaleUpRequest.Increase+delta <= 0 {
		// increase <= 0 means that there is no scale-up intent really
		delete(csr.scaleUpRequests, nodeGroup.Id())
		return
	}

	scaleUpRequest.Increase += delta
	if delta > 0 {
		// if we are actually adding new nodes shift Time and ExpectedAddTime
		scaleUpRequest.Time = currentTime
		scaleUpRequest.ExpectedAddTime = currentTime.Add(maxNodeProvisionTime)
		scaleUpRequest.obsSeq = csr.obsSeq
	}
}

// RegisterScaleDown is a no-op retained to satisfy nodegroupchange.NodeGroupChangeObserver.
// ClusterStateRegistry does not track individual scale-down requests.
func (csr *ClusterStateRegistry) RegisterScaleDown(_ cloudprovider.NodeGroup, _ string, _ time.Time, _ time.Time) {
}

type failedScaleUp struct {
	nodeGroup        cloudprovider.NodeGroup
	delta            int
	errorInfo        cloudprovider.InstanceErrorInfo
	revertTargetSize bool
}

// To be executed under a lock.
func (csr *ClusterStateRegistry) updateScaleRequests(ctx context.Context, currentTime time.Time, obs *observer.Observation, seq uint64, upcomingBeforeObs sets.Set[string]) []failedScaleUp {
	logger := klog.FromContext(ctx)
	var failedScaleUps []failedScaleUp

	runningIDs := sets.New[string]()
	var obsUpcomingIDs sets.Set[string]
	if obs != nil {
		for _, ng := range obs.RunningNodeGroups {
			runningIDs.Insert(ng.Id())
		}
		obsUpcomingIDs = obs.UpcomingNodeGroupIDs
	}

	for nodeGroupName, scaleUpRequest := range csr.scaleUpRequests {
		if obsUpcomingIDs.Has(nodeGroupName) ||
			(!runningIDs.Has(nodeGroupName) && upcomingBeforeObs.Has(nodeGroupName)) ||
			(seq > 0 && scaleUpRequest.obsSeq >= seq) {
			continue
		}
		if !csr.areThereUpcomingNodesInNodeGroupLocked(ctx, nodeGroupName, scaleUpRequest.IgnoreUnregisteredBefore, obs) {
			// scale up finished successfully, remove request
			delete(csr.scaleUpRequests, nodeGroupName)
			logger.V(4).Info("Scale up in group finished successfully", "nodeGroupName", nodeGroupName, "duration", currentTime.Sub(scaleUpRequest.Time))
			continue
		}

		if scaleUpRequest.ExpectedAddTime.Before(currentTime) {
			logger.Info("Scale-up timed out for node group after", "nodeGroupName", nodeGroupName, "duration", currentTime.Sub(scaleUpRequest.Time))
			csr.logRecorder.Eventf(apiv1.EventTypeWarning, "ScaleUpTimedOut",
				"Nodes added to group %s failed to register within %v",
				scaleUpRequest.NodeGroup.Id(), currentTime.Sub(scaleUpRequest.Time))
			failedScaleUps = append(failedScaleUps, failedScaleUp{
				nodeGroup: scaleUpRequest.NodeGroup,
				delta:     scaleUpRequest.Increase,
				errorInfo: cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OtherErrorClass,
					ErrorCode:    string(metrics.Timeout),
					ErrorMessage: fmt.Sprintf("Scale-up timed out for node group %v after %v", nodeGroupName, currentTime.Sub(scaleUpRequest.Time)),
				},
				revertTargetSize: scaleUpRequest.Increase > 0,
			})

			delete(csr.scaleUpRequests, nodeGroupName)
		}
	}

	return failedScaleUps
}

// Doesn't need csr lock, because both templateNodeInfoRegistry and backoff are thread-safe.
func (csr *ClusterStateRegistry) backoffNodeGroup(ctx context.Context, nodeGroup cloudprovider.NodeGroup, errorInfo cloudprovider.InstanceErrorInfo, currentTime time.Time) {
	logger := klog.FromContext(ctx)
	nodeGroupInfo, found := csr.templateNodeInfoRegistry.GetNodeInfo(nodeGroup.Id())
	if !found {
		logger.Error(nil, "Cannot backoff node group: failed to get template node info", "nodeGroupId", nodeGroup.Id())
		return
	}
	backoffUntil := csr.backoff.Backoff(nodeGroup, nodeGroupInfo, errorInfo, currentTime)
	logger.Info("Disabling scale-up for node group", "nodeGroupId", nodeGroup.Id(), "backoffUntil", backoffUntil, "errorClass", errorInfo.ErrorClass, "errorCode", errorInfo.ErrorCode)
}

// RegisterFailedScaleUp should be called after getting error from cloudprovider
// when trying to scale-up node group. It will mark this group as not safe to autoscale
// for some time.
func (csr *ClusterStateRegistry) RegisterFailedScaleUp(ctx context.Context, nodeGroup cloudprovider.NodeGroup, delta int, errorInfo cloudprovider.InstanceErrorInfo, currentTime time.Time) {
	csr.backoffNodeGroup(ctx, nodeGroup, errorInfo, currentTime)
}

// RegisterRemovedUnregisteredNodes should be called after removing nodes that failed to register within
// maxNodeProvisionTime. Their removal is treated as a timed out scale-up: the removed nodes no longer count towards
// the active scale-up request, and the node group is backed off. Otherwise, the decreased target size could make the
// scale-up request look fulfilled before it times out (e.g. when registered nodes outnumber the target size during a
// zonal outage), so the node group would never be backed off and pending pods would never fail over to other node
// groups.
func (csr *ClusterStateRegistry) RegisterRemovedUnregisteredNodes(ctx context.Context, nodeGroup cloudprovider.NodeGroup, removed int, currentTime time.Time) {
	csr.RegisterScaleUp(ctx, nodeGroup, -removed, currentTime)
	// Usually a scale-up times out shortly before its nodes are removed. Don't back off the node group again then.
	if backoffStatus := csr.BackoffStatusForNodeGroup(ctx, nodeGroup, currentTime); backoffStatus.IsBackedOff && backoffStatus.ErrorInfo.ErrorCode == string(metrics.Timeout) {
		return
	}
	csr.logRecorder.Eventf(apiv1.EventTypeWarning, "ScaleUpTimedOut",
		"%d nodes added to group %s failed to register within max node provision time", removed, nodeGroup.Id())
	csr.scaleStateNotifier.RegisterFailedScaleUp(ctx, nodeGroup, removed, cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OtherErrorClass,
		ErrorCode:    string(metrics.Timeout),
		ErrorMessage: fmt.Sprintf("%d nodes of node group %v failed to register within max node provision time", removed, nodeGroup.Id()),
	}, currentTime)
}

// RegisterFailedScaleDown records failed scale-down for a nodegroup.
// We don't need to implement this function for cluster state registry
func (csr *ClusterStateRegistry) RegisterFailedScaleDown(_ cloudprovider.NodeGroup, _ string, _ time.Time) {
}

func (csr *ClusterStateRegistry) prepareObservation(ctx context.Context) (uint64, sets.Set[string], sets.Set[string]) {
	csr.Lock()
	csr.obsSeq++
	seq := csr.obsSeq
	prevObs := csr.latestObservation()
	scalingUpIDs := sets.New[string]()
	activeReqGroups := make([]cloudprovider.NodeGroup, 0, len(csr.scaleUpRequests))
	for ngID, req := range csr.scaleUpRequests {
		activeReqGroups = append(activeReqGroups, req.NodeGroup)
		if csr.isNodeGroupScalingUpLocked(ctx, ngID, prevObs) {
			scalingUpIDs.Insert(ngID)
		}
	}
	csr.Unlock()

	upcomingBeforeObs := sets.New[string]()
	for _, ng := range activeReqGroups {
		if ng != nil && csr.asyncNodeGroupStateChecker.IsUpcoming(ng) {
			id := ng.Id()
			upcomingBeforeObs.Insert(id)
			// If this group flips to running before Observe calls NodeGroups, ensure its instance cache entry is refreshed.
			scalingUpIDs.Insert(id)
		}
	}
	return seq, upcomingBeforeObs, scalingUpIDs
}

// UpdateNodes updates the state of the nodes in the ClusterStateRegistry and recalculates the stats
func (csr *ClusterStateRegistry) UpdateNodes(ctx context.Context, nodes []*apiv1.Node, currentTime time.Time) error {
	seq, upcomingBeforeObs, scalingUpIDs := csr.prepareObservation(ctx)
	obs, err := csr.observer.Observe(ctx, nodes, currentTime, observer.WithInvalidateCacheForNodeGroups(scalingUpIDs))
	if obs != nil {
		metrics.UpdateNodeGroupsCount(obs.AutoscaledNodeGroupsCount, obs.AutoprovisionedNodeGroupsCount)
	}
	if err != nil {
		return err
	}
	metrics.UpdateNodeGroupTargetSize(obs.TargetSizes)

	// Clean up stale backoff info outside csr.Lock().
	csr.backoff.RemoveStaleBackoffData(currentTime)

	failedScaleUps := csr.updateClusterStateRegistry(ctx, currentTime, obs, seq, upcomingBeforeObs)

	// Revert timed-out scale-ups and notify observers outside the ClusterStateRegistry lock,
	// because cloud provider RPCs and observers may take their own locks.
	logger := klog.FromContext(ctx)
	for _, f := range failedScaleUps {
		if !f.revertTargetSize {
			continue
		}
		// Attempt to revert the failed scale-up by decreasing target size.
		// This prevents cloud providers from indefinitely retrying failed provisioning attempts.
		nodeGroupName := f.nodeGroup.Id()
		logger.Info("Reverting timed-out scale-up for node group by decreasing target size", "nodeGroupName", nodeGroupName, "increase", f.delta)
		if err := f.nodeGroup.DecreaseTargetSize(ctx, -f.delta); err != nil {
			logger.Info("Failed to revert timed-out scale-up for node group", "nodeGroupName", nodeGroupName, "err", err)
			csr.logRecorder.Eventf(apiv1.EventTypeWarning, "FailedToRevertScaleUp",
				"Failed to decrease target size for group %s after scale-up timeout: %v",
				nodeGroupName, err)
		}
	}
	for _, f := range failedScaleUps {
		csr.scaleStateNotifier.RegisterFailedScaleUp(ctx, f.nodeGroup, f.delta, f.errorInfo, currentTime)
	}
	return nil
}

func (csr *ClusterStateRegistry) updateClusterStateRegistry(ctx context.Context, currentTime time.Time, obs *observer.Observation, seq uint64, upcomingBeforeObs sets.Set[string]) []failedScaleUp {
	csr.Lock()
	defer csr.Unlock()

	// update acceptable ranges based on requests from last loop and targetSizes
	// updateScaleRequests relies on acceptableRanges being up to date
	csr.updateAcceptableRanges(obs, seq, upcomingBeforeObs)
	failedScaleUps := csr.updateScaleRequests(ctx, currentTime, obs, seq, upcomingBeforeObs)
	failedScaleUps = append(failedScaleUps, csr.handleInstanceCreationErrors(ctx, currentTime, obs)...)
	// recalculate acceptable ranges after removing timed out requests
	csr.updateAcceptableRanges(obs, seq, upcomingBeforeObs)
	csr.updateIncorrectNodeGroupSizes(ctx, currentTime, obs)
	return failedScaleUps
}

// Recalculate recalculates cluster state after scale-ups or scale-downs.
func (csr *ClusterStateRegistry) Recalculate(ctx context.Context) {
	logger := klog.FromContext(ctx)
	seq, upcomingBeforeObs, _ := csr.prepareObservation(ctx)
	obs, err := csr.observer.RefreshTargetSizes(ctx)
	if err != nil {
		logger.Info("Failed to get target sizes, when trying to recalculate cluster state", "err", err)
	}

	csr.Lock()
	defer csr.Unlock()
	csr.updateAcceptableRanges(obs, seq, upcomingBeforeObs)
}

// IsClusterHealthy returns true if the cluster health is within the acceptable limits
func (csr *ClusterStateRegistry) IsClusterHealthy() bool {
	csr.Lock()
	defer csr.Unlock()
	return csr.isClusterHealthyLocked(csr.latestObservation())
}

func (csr *ClusterStateRegistry) isClusterHealthyLocked(obs *observer.Observation) bool {
	if obs == nil {
		return true
	}
	totalUnready := len(obs.TotalReadiness.Unready)

	if totalUnready > csr.config.OkTotalUnreadyCount &&
		float64(totalUnready) > csr.config.MaxTotalUnreadyPercentage/100.0*float64(len(obs.TotalReadiness.Registered)) {
		return false
	}

	return true
}

// IsNodeGroupHealthy returns true if the node group health is within the acceptable limits
func (csr *ClusterStateRegistry) IsNodeGroupHealthy(ctx context.Context, nodeGroupName string) bool {
	csr.Lock()
	defer csr.Unlock()
	return csr.isNodeGroupHealthyLocked(ctx, nodeGroupName, csr.latestObservation())
}

func (csr *ClusterStateRegistry) isNodeGroupHealthyLocked(ctx context.Context, nodeGroupName string, obs *observer.Observation) bool {
	logger := klog.FromContext(ctx)
	acceptable, found := csr.acceptableRanges[nodeGroupName]
	if !found {
		logger.V(5).Info("Failed to find acceptable ranges", "nodeGroupName", nodeGroupName)
		return false
	}

	var readiness Readiness
	found = false
	if obs != nil {
		readiness, found = obs.PerNodeGroupReadiness[nodeGroupName]
	}
	if !found {
		// No nodes but target == 0 or just scaling up.
		if acceptable.currentTarget == 0 || (acceptable.minNodes == 0 && acceptable.currentTarget > 0) {
			return true
		}
		logger.V(5).Info("Failed to find readiness information", "nodeGroupName", nodeGroupName)
		return false
	}

	unjustifiedUnready := 0
	// Too few nodes, something is missing. Below the expected node count.
	if len(readiness.Ready)+len(readiness.Suspended) < acceptable.minNodes {
		unjustifiedUnready += acceptable.minNodes - len(readiness.Ready) - len(readiness.Suspended)
	}
	if unjustifiedUnready > csr.config.OkTotalUnreadyCount &&
		float64(unjustifiedUnready) > csr.config.MaxTotalUnreadyPercentage/100.0*
			float64(len(readiness.Ready)+len(readiness.Unready)+len(readiness.NotStarted)+len(readiness.Suspended)) {
		return false
	}

	return true
}

// BackoffStatusForNodeGroup queries the backoff status of the node group
func (csr *ClusterStateRegistry) BackoffStatusForNodeGroup(ctx context.Context, nodeGroup cloudprovider.NodeGroup, now time.Time) backoff.Status {
	logger := klog.FromContext(ctx)
	if csr.templateNodeInfoRegistry == nil {
		return backoff.Status{IsBackedOff: false}
	}
	nodeGroupInfo, found := csr.templateNodeInfoRegistry.GetNodeInfo(nodeGroup.Id())
	if !found {
		logger.Error(nil, "Cannot get backoff status for node group: failed to get template node info", "nodeGroupId", nodeGroup.Id())
		return backoff.Status{IsBackedOff: false}
	}
	return csr.backoff.BackoffStatus(nodeGroup, nodeGroupInfo, now)
}

// NodeGroupScaleUpSafety returns information about node group safety to be scaled up now.
func (csr *ClusterStateRegistry) NodeGroupScaleUpSafety(ctx context.Context, nodeGroup cloudprovider.NodeGroup, now time.Time) NodeGroupScalingSafety {
	logger := klog.FromContext(ctx)
	isHealthy := csr.IsNodeGroupHealthy(ctx, nodeGroup.Id())
	var backoffStatus backoff.Status
	nodeGroupInfo, found := csr.templateNodeInfoRegistry.GetNodeInfo(nodeGroup.Id())
	if !found {
		logger.Error(nil, "Cannot get backoff status for node group: failed to get template node info", "nodeGroupId", nodeGroup.Id())
		backoffStatus = backoff.Status{IsBackedOff: false}
	} else {
		backoffStatus = csr.backoff.BackoffStatus(nodeGroup, nodeGroupInfo, now)
	}
	return newNodeGroupScalingSafety(isHealthy, backoffStatus)
}

func newNodeGroupScalingSafety(isHealthy bool, backoffStatus backoff.Status) NodeGroupScalingSafety {
	return NodeGroupScalingSafety{
		SafeToScale:   isHealthy && !backoffStatus.IsBackedOff,
		Healthy:       isHealthy,
		BackoffStatus: backoffStatus,
	}
}

func (csr *ClusterStateRegistry) getUpcomingNodesInNodeGroupLocked(ctx context.Context, nodeGroupName string, obs *observer.Observation) (upcoming int, ok bool) {
	logger := klog.FromContext(ctx)
	if len(csr.acceptableRanges) == 0 {
		logger.Info("AcceptableRanges have not been populated yet. Skip checking")

		return 0, false
	}

	acceptable, found := csr.acceptableRanges[nodeGroupName]
	if !found {
		logger.Info("Failed to find acceptable ranges", "nodeGroupName", nodeGroupName)
		return 0, false
	}

	var readiness Readiness
	found = false
	if obs != nil {
		readiness, found = obs.PerNodeGroupReadiness[nodeGroupName]
	}
	if !found {
		if acceptable.minNodes != 0 {
			// No need to warn if node group has size 0 (was scaled to 0 before).
			logger.Info("Failed to find readiness information", "nodeGroupName", nodeGroupName)
		}
		return acceptable.currentTarget, true
	}
	// TODO: Unify the logic determining the input to calculateUpcomingNodesInNodeGroup() with GetUpcomingNodes().
	return calculateUpcomingNodesInNodeGroup(readiness, acceptable), true
}

func (csr *ClusterStateRegistry) areThereUpcomingNodesInNodeGroupLocked(ctx context.Context, nodeGroupName string, ignoreUnregisteredBefore time.Time, obs *observer.Observation) bool {
	upcoming, ok := csr.getUpcomingNodesInNodeGroupLocked(ctx, nodeGroupName, obs)
	if !ok {
		// An unknown target size doesn't mean that the scale-up has finished. Keep waiting for it, until it times out.
		return csr.unknownTargetSizes[nodeGroupName]
	}
	if obs != nil {
		// Long-unregistered nodes aren't upcoming, but the ones added by this request haven't fulfilled it.
		for _, name := range obs.PerNodeGroupReadiness[nodeGroupName].LongUnregistered {
			if !obs.UnregisteredNodes[name].UnregisteredSince.Before(ignoreUnregisteredBefore) {
				upcoming++
			}
		}
	}
	return upcoming > 0
}

// IsNodeGroupRegistered returns true if the node group is registered in cluster state.
func (csr *ClusterStateRegistry) IsNodeGroupRegistered(nodeGroupName string) bool {
	csr.Lock()
	defer csr.Unlock()
	_, found := csr.acceptableRanges[nodeGroupName]
	return found
}

// IsNodeGroupAtTargetSize returns true if the number of nodes provisioned in the group is equal to the target number of nodes.
func (csr *ClusterStateRegistry) IsNodeGroupAtTargetSize(nodeGroupName string) bool {
	csr.Lock()
	defer csr.Unlock()
	upcoming, ok := csr.getUpcomingNodesInNodeGroupLocked(context.TODO(), nodeGroupName, csr.latestObservation())
	if !ok {
		return false
	}
	return upcoming == 0
}

// IsNodeGroupScalingUp returns true if the node group is currently scaling up.
func (csr *ClusterStateRegistry) IsNodeGroupScalingUp(ctx context.Context, nodeGroupName string) bool {
	csr.Lock()
	defer csr.Unlock()
	return csr.isNodeGroupScalingUpLocked(ctx, nodeGroupName, csr.latestObservation())
}

func (csr *ClusterStateRegistry) isNodeGroupScalingUpLocked(ctx context.Context, nodeGroupName string, obs *observer.Observation) bool {
	scaleUpRequest, found := csr.scaleUpRequests[nodeGroupName]
	if !found {
		return false
	}
	if csr.unobservedScaleUps.Has(nodeGroupName) {
		return true
	}
	return csr.areThereUpcomingNodesInNodeGroupLocked(ctx, nodeGroupName, scaleUpRequest.IgnoreUnregisteredBefore, obs)
}

// HasNodeGroupStartedScaleUp returns true if the node group has started scale up regardless
// of whether there are any upcoming nodes. This is useful in the case when the node group's
// size reverts back to its previous size before the next UpdatesCall and we want to know
// if a scale up for node group has started.
func (csr *ClusterStateRegistry) HasNodeGroupStartedScaleUp(nodeGroupName string) bool {
	csr.Lock()
	defer csr.Unlock()
	_, found := csr.scaleUpRequests[nodeGroupName]
	return found
}

// acceptableRange contains information about acceptable size of a node group.
type acceptableRange struct {
	// minNodes is the minimum number of nodes in the group.
	minNodes int
	// currentTarget is the current target size of the group.
	currentTarget int
}

// updateAcceptableRanges updates cluster state registry with how many nodes can be in a cluster.
// The function assumes that the nodeGroup.TargetSize() is the desired number of nodes.
// So if there has been a recent scale up of size 5 then there should be at least targetSize-5
// nodes in ready state.
func (csr *ClusterStateRegistry) updateAcceptableRanges(obs *observer.Observation, seq uint64, upcomingBeforeObs sets.Set[string]) {
	result := make(map[string]acceptableRange)
	// The target size of node groups for which it couldn't be determined must not be assumed to be 0, otherwise
	// their scale-up requests would be considered fulfilled.
	unknownTargetSizes := make(map[string]bool)
	unobservedScaleUps := sets.New[string]()

	var runningNodeGroups []cloudprovider.NodeGroup
	var runningTargetSizes map[string]int
	var perNodeGroupReadiness map[string]Readiness
	var obsUpcomingIDs sets.Set[string]
	if obs != nil {
		runningNodeGroups = obs.RunningNodeGroups
		runningTargetSizes = obs.RunningTargetSizes
		perNodeGroupReadiness = obs.PerNodeGroupReadiness
		obsUpcomingIDs = obs.UpcomingNodeGroupIDs
	}

	for _, nodeGroup := range runningNodeGroups {
		id := nodeGroup.Id()
		size, found := runningTargetSizes[id]
		if !found {
			unknownTargetSizes[id] = true
			continue
		}
		readiness := perNodeGroupReadiness[id]
		result[id] = acceptableRange{
			minNodes:      size - len(readiness.LongUnregistered),
			currentTarget: size,
		}
	}
	for nodeGroupName, scaleUpRequest := range csr.scaleUpRequests {
		if unknownTargetSizes[nodeGroupName] {
			continue
		}
		accRange, found := result[nodeGroupName]
		if !found {
			if (seq > 0 && scaleUpRequest.obsSeq >= seq) || upcomingBeforeObs.Has(nodeGroupName) || obsUpcomingIDs.Has(nodeGroupName) {
				unknownTargetSizes[nodeGroupName] = true
			}
			continue
		}
		if seq > 0 && scaleUpRequest.obsSeq >= seq {
			unobservedScaleUps.Insert(nodeGroupName)
		}
		accRange.minNodes -= scaleUpRequest.Increase
		result[nodeGroupName] = accRange
	}
	csr.acceptableRanges = result
	csr.unknownTargetSizes = unknownTargetSizes
	csr.unobservedScaleUps = unobservedScaleUps
}

// Readiness contains readiness information about a group of nodes.
type Readiness = observer.Readiness

// Calculates which node groups have incorrect size.
func (csr *ClusterStateRegistry) updateIncorrectNodeGroupSizes(ctx context.Context, currentTime time.Time, obs *observer.Observation) {
	logger := klog.FromContext(ctx)
	result := make(map[string]IncorrectNodeGroupSize)
	if obs == nil {
		csr.incorrectNodeGroupSizes = result
		return
	}
	for _, nodeGroup := range obs.RunningNodeGroups {
		accRange, found := csr.acceptableRanges[nodeGroup.Id()]
		if !found {
			logger.Info("Acceptable range for node group not found", "nodeGroupId", nodeGroup.Id())
			continue
		}
		readiness, found := obs.PerNodeGroupReadiness[nodeGroup.Id()]
		if !found {
			// if minNodes == 0 node group has been scaled to 0 and everything's fine
			if accRange.minNodes != 0 {
				logger.Info("Readiness for node group not found", "nodeGroupId", nodeGroup.Id())
			}
			continue
		}
		unregisteredNodes := len(readiness.Unregistered) + len(readiness.LongUnregistered)
		if len(readiness.Registered) > accRange.currentTarget ||
			len(readiness.Registered) < accRange.currentTarget-unregisteredNodes {
			incorrect := IncorrectNodeGroupSize{
				CurrentSize:   len(readiness.Registered),
				ExpectedSize:  accRange.currentTarget,
				FirstObserved: currentTime,
			}
			existing, found := csr.incorrectNodeGroupSizes[nodeGroup.Id()]
			if found {
				if incorrect.CurrentSize == existing.CurrentSize &&
					incorrect.ExpectedSize == existing.ExpectedSize {
					incorrect = existing
				}
			}
			result[nodeGroup.Id()] = incorrect
		}
	}
	csr.incorrectNodeGroupSizes = result
}

// GetUnregisteredNodes returns a list of all unregistered nodes.
func (csr *ClusterStateRegistry) GetUnregisteredNodes() []UnregisteredNode {
	return csr.latestObservation().UnregisteredNodesList()
}

// UpdateScaleDownCandidates updates scale down candidates
func (csr *ClusterStateRegistry) UpdateScaleDownCandidates(ctx context.Context, nodes []*scaledown.UnneededNode, now time.Time) {
	logger := klog.FromContext(ctx)
	result := make(map[string][]string)
	for _, node := range nodes {
		group, err := csr.cloudProvider.NodeGroupForNode(ctx, node.Node)
		if err != nil {
			logger.Info("Failed to get node group for node", "nodeName", node.Node.Name, "err", err)
			continue
		}
		if group == nil {
			continue
		}
		result[group.Id()] = append(result[group.Id()], node.Node.Name)
	}
	csr.Lock()
	defer csr.Unlock()
	csr.candidatesForScaleDown = result
	csr.lastScaleDownUpdateTime = now
}

type nodeGroupStatusMeta struct {
	id            string
	minSize       int
	maxSize       int
	backoffStatus backoff.Status
}

// GetStatus returns ClusterAutoscalerStatus with the current cluster autoscaler status.
func (csr *ClusterStateRegistry) GetStatus(ctx context.Context, now time.Time) *api.ClusterAutoscalerStatus {
	// Collect cloud provider and backoff metadata outside csr.Lock() using the latest observation.
	obs := csr.latestObservation()
	var runningNodeGroups []cloudprovider.NodeGroup
	var perNgReadiness map[string]Readiness
	var totalReadiness Readiness
	if obs != nil {
		runningNodeGroups = obs.RunningNodeGroups
		perNgReadiness = obs.PerNodeGroupReadiness
		totalReadiness = obs.TotalReadiness
	}

	metas := make([]nodeGroupStatusMeta, 0, len(runningNodeGroups))
	for _, nodeGroup := range runningNodeGroups {
		metas = append(metas, nodeGroupStatusMeta{
			id:            nodeGroup.Id(),
			minSize:       nodeGroup.MinSize(ctx),
			maxSize:       nodeGroup.MaxSize(ctx),
			backoffStatus: csr.BackoffStatusForNodeGroup(ctx, nodeGroup, now),
		})
	}

	csr.Lock()
	defer csr.Unlock()

	result := &api.ClusterAutoscalerStatus{
		AutoscalerStatus: api.ClusterAutoscalerRunning,
		NodeGroups:       make([]api.NodeGroupStatus, 0, len(metas)),
	}
	nodeGroupsLastStatus := make(map[string]api.NodeGroupStatus)
	for _, nodeGroup := range csr.lastStatus.NodeGroups {
		nodeGroupsLastStatus[nodeGroup.Name] = nodeGroup
	}
	for _, meta := range metas {
		nodeGroupStatus := api.NodeGroupStatus{
			Name: meta.id,
		}
		readiness := perNgReadiness[meta.id]
		acceptable := csr.acceptableRanges[meta.id]
		nodeGroupLastStatus := nodeGroupsLastStatus[meta.id]

		isHealthy := csr.isNodeGroupHealthyLocked(ctx, meta.id, obs)
		isScaleUpInProgress := csr.isNodeGroupScalingUpLocked(ctx, meta.id, obs)
		scaleUpSafety := newNodeGroupScalingSafety(isHealthy, meta.backoffStatus)

		// Health.
		nodeGroupStatus.Health = buildHealthStatusNodeGroup(
			isHealthy, readiness, acceptable, meta.minSize, meta.maxSize, nodeGroupLastStatus.Health)

		// Scale up.
		nodeGroupStatus.ScaleUp = buildScaleUpStatusNodeGroup(
			readiness, isScaleUpInProgress, scaleUpSafety, nodeGroupLastStatus.ScaleUp)

		// Scale down.
		nodeGroupStatus.ScaleDown = buildScaleDownStatusNodeGroup(
			csr.candidatesForScaleDown[meta.id], csr.lastScaleDownUpdateTime, nodeGroupLastStatus.ScaleDown)

		result.NodeGroups = append(result.NodeGroups, nodeGroupStatus)
	}
	result.ClusterWide.Health =
		buildHealthStatusClusterwide(csr.isClusterHealthyLocked(obs), totalReadiness, csr.lastStatus.ClusterWide.Health)
	result.ClusterWide.ScaleUp =
		buildScaleUpStatusClusterwide(result.NodeGroups, totalReadiness, csr.lastStatus.ClusterWide.ScaleUp)
	result.ClusterWide.ScaleDown =
		buildScaleDownStatusClusterwide(csr.candidatesForScaleDown, csr.lastScaleDownUpdateTime, csr.lastStatus.ClusterWide.ScaleDown)

	csr.lastStatus = result
	return result
}

// GetClusterReadiness returns a cloned copy of the current readiness stats of the cluster.
func (csr *ClusterStateRegistry) GetClusterReadiness() Readiness {
	obs := csr.latestObservation()
	if obs == nil {
		return Readiness{}
	}
	return obs.TotalReadiness.Clone()
}

func buildNodeCount(readiness Readiness) api.NodeCount {
	return api.NodeCount{
		Registered: api.RegisteredNodeCount{
			Total:        len(readiness.Registered),
			Ready:        len(readiness.Ready),
			NotStarted:   len(readiness.NotStarted),
			Suspended:    len(readiness.Suspended),
			BeingDeleted: len(readiness.Deleted),
			Unready: api.RegisteredUnreadyNodeCount{
				Total:           len(readiness.Unready),
				ResourceUnready: len(readiness.ResourceUnready),
			},
		},
		LongUnregistered: len(readiness.LongUnregistered),
		Unregistered:     len(readiness.Unregistered),
	}
}

func buildHealthStatusNodeGroup(isHealthy bool, readiness Readiness, acceptable acceptableRange, minSize, maxSize int, lastStatus api.NodeGroupHealthCondition) api.NodeGroupHealthCondition {
	condition := api.NodeGroupHealthCondition{
		NodeCounts:          buildNodeCount(readiness),
		CloudProviderTarget: acceptable.currentTarget,
		MinSize:             minSize,
		MaxSize:             maxSize,
		LastProbeTime:       metav1.Time{Time: readiness.Time},
	}
	if isHealthy {
		condition.Status = api.ClusterAutoscalerHealthy
	} else {
		condition.Status = api.ClusterAutoscalerUnhealthy
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

func buildScaleUpStatusNodeGroup(readiness Readiness, isScaleUpInProgress bool, scaleUpSafety NodeGroupScalingSafety, lastStatus api.NodeGroupScaleUpCondition) api.NodeGroupScaleUpCondition {
	condition := api.NodeGroupScaleUpCondition{
		LastProbeTime: metav1.Time{Time: readiness.Time},
	}
	if isScaleUpInProgress {
		condition.Status = api.ClusterAutoscalerInProgress
	} else if !scaleUpSafety.Healthy {
		condition.Status = api.ClusterAutoscalerUnhealthy
	} else if !scaleUpSafety.SafeToScale {
		condition.Status = api.ClusterAutoscalerBackoff
		condition.BackoffInfo = api.BackoffInfo{
			ErrorCode:    scaleUpSafety.BackoffStatus.ErrorInfo.ErrorCode,
			ErrorMessage: truncateIfExceedMaxLength(scaleUpSafety.BackoffStatus.ErrorInfo.ErrorMessage, maxErrorMessageSize),
		}
	} else {
		condition.Status = api.ClusterAutoscalerNoActivity
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

func buildScaleDownStatusNodeGroup(candidates []string, lastProbed time.Time, lastStatus api.ScaleDownCondition) api.ScaleDownCondition {
	condition := api.ScaleDownCondition{
		Candidates:    len(candidates),
		LastProbeTime: metav1.Time{Time: lastProbed},
	}
	if len(candidates) > 0 {
		condition.Status = api.ClusterAutoscalerCandidatesPresent
	} else {
		condition.Status = api.ClusterAutoscalerNoCandidates
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

func buildHealthStatusClusterwide(isHealthy bool, readiness Readiness, lastStatus api.ClusterHealthCondition) api.ClusterHealthCondition {
	condition := api.ClusterHealthCondition{
		NodeCounts:    buildNodeCount(readiness),
		LastProbeTime: metav1.Time{Time: readiness.Time},
	}
	if isHealthy {
		condition.Status = api.ClusterAutoscalerHealthy
	} else {
		condition.Status = api.ClusterAutoscalerUnhealthy
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

func buildScaleUpStatusClusterwide(nodeGroupsStatuses []api.NodeGroupStatus, readiness Readiness, lastStatus api.ClusterScaleUpCondition) api.ClusterScaleUpCondition {
	isScaleUpInProgress := false
	for _, nodeGroupStatus := range nodeGroupsStatuses {
		if nodeGroupStatus.ScaleUp.Status == api.ClusterAutoscalerInProgress {
			isScaleUpInProgress = true
			break
		}
	}
	condition := api.ClusterScaleUpCondition{
		LastProbeTime: metav1.Time{Time: readiness.Time},
	}
	if isScaleUpInProgress {
		condition.Status = api.ClusterAutoscalerInProgress
	} else {
		condition.Status = api.ClusterAutoscalerNoActivity
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

func buildScaleDownStatusClusterwide(candidates map[string][]string, lastProbed time.Time, lastStatus api.ScaleDownCondition) api.ScaleDownCondition {
	totalCandidates := 0
	for _, val := range candidates {
		totalCandidates += len(val)
	}
	condition := api.ScaleDownCondition{
		Candidates:    totalCandidates,
		LastProbeTime: metav1.Time{Time: lastProbed},
	}
	if totalCandidates > 0 {
		condition.Status = api.ClusterAutoscalerCandidatesPresent
	} else {
		condition.Status = api.ClusterAutoscalerNoCandidates
	}
	if condition.Status == lastStatus.Status {
		condition.LastTransitionTime = lastStatus.LastTransitionTime
	} else {
		condition.LastTransitionTime = condition.LastProbeTime
	}
	return condition
}

// GetIncorrectNodeGroupSize gets IncorrectNodeGroupSizeInformation for the given node group.
func (csr *ClusterStateRegistry) GetIncorrectNodeGroupSize(nodeGroupName string) *IncorrectNodeGroupSize {
	csr.Lock()
	defer csr.Unlock()
	result, found := csr.incorrectNodeGroupSizes[nodeGroupName]
	if !found {
		return nil
	}
	return &result
}

// ResetIncorrectNodeGroupSizeObservation sets the time the incorrect size of the given node group was
// first observed to the given time. It makes a failed attempt to fix the size wait for the node group's
// max node provision time again before the next attempt. The new time is kept for as long as the sizes
// stay the same.
func (csr *ClusterStateRegistry) ResetIncorrectNodeGroupSizeObservation(nodeGroupName string, currentTime time.Time) {
	csr.Lock()
	defer csr.Unlock()
	incorrect, found := csr.incorrectNodeGroupSizes[nodeGroupName]
	if !found {
		return
	}
	incorrect.FirstObserved = currentTime
	csr.incorrectNodeGroupSizes[nodeGroupName] = incorrect
}

type pendingUpcomingBackoffCheck struct {
	nodeGroup     cloudprovider.NodeGroup
	newNodes      int
	backedNodes   int
	unbackedNodes int
	notStarted    []string
}

// GetUpcomingNodes returns how many new nodes will be added shortly to the node groups or should become ready soon.
// The function may overestimate the number of nodes. The second return value contains the names of upcoming nodes
// that are already registered in the cluster.
func (csr *ClusterStateRegistry) GetUpcomingNodes(ctx context.Context) (upcomingCounts map[string]int, registeredNodeNames map[string][]string) {
	logger := klog.FromContext(ctx)
	upcomingCounts = map[string]int{}
	registeredNodeNames = map[string][]string{}

	obs := csr.latestObservation()
	var runningNodeGroups []cloudprovider.NodeGroup
	var perNgReadiness map[string]Readiness
	if obs != nil {
		for id := range obs.UpcomingNodeGroupIDs {
			if size, ok := obs.TargetSizes[id]; ok {
				if size >= 0 {
					upcomingCounts[id] = size
				}
			} else {
				upcomingCounts[id] = 0
			}
		}
		runningNodeGroups = obs.RunningNodeGroups
		perNgReadiness = obs.PerNodeGroupReadiness
	} else if csr.cloudProvider != nil {
		// Pure-read fallback before the first UpdateNodes/Recalculate observation (does not mutate Latest()).
		for _, nodeGroup := range csr.cloudProvider.NodeGroups(ctx) {
			if csr.asyncNodeGroupStateChecker.IsUpcoming(nodeGroup) {
				size, err := nodeGroup.TargetSize(ctx)
				if size >= 0 || err != nil {
					upcomingCounts[nodeGroup.Id()] = size
				}
			}
		}
	}

	backoffChecks := csr.collectRunningUpcomingNodesLocked(ctx, runningNodeGroups, perNgReadiness, upcomingCounts, registeredNodeNames)
	for _, check := range backoffChecks {
		id := check.nodeGroup.Id()
		upcoming := check.backedNodes
		if backoffStatus := csr.BackoffStatusForNodeGroup(ctx, check.nodeGroup, time.Now()); backoffStatus.IsBackedOff {
			logger.V(4).Info("Skipping unbacked upcoming nodes for backed-off node group", "nodeCount", check.unbackedNodes, "backedNodeCount", check.backedNodes, "nodeGroupId", id, "errorMessage", backoffStatus.ErrorInfo.ErrorMessage)
		} else {
			upcoming = check.newNodes
		}
		if upcoming <= 0 {
			continue
		}
		upcomingCounts[id] = upcoming
		registeredNodeNames[id] = check.notStarted
	}
	return upcomingCounts, registeredNodeNames
}

func (csr *ClusterStateRegistry) collectRunningUpcomingNodesLocked(ctx context.Context, runningNodeGroups []cloudprovider.NodeGroup, perNgReadiness map[string]Readiness, upcomingCounts map[string]int, registeredNodeNames map[string][]string) []pendingUpcomingBackoffCheck {
	logger := klog.FromContext(ctx)
	csr.Lock()
	defer csr.Unlock()

	var backoffChecks []pendingUpcomingBackoffCheck
	for _, nodeGroup := range runningNodeGroups {
		id := nodeGroup.Id()
		readiness := perNgReadiness[id]
		ar := csr.acceptableRanges[id]
		// TODO: Unify the logic determining the input to calculateUpcomingNodesInNodeGroup() with getUpcomingNodesInNodeGroupLocked().
		newNodes := calculateUpcomingNodesInNodeGroup(readiness, ar)
		if newNodes <= 0 {
			// Negative value is unlikely but theoretically possible.
			continue
		}
		// Upcoming nodes are split into two categories:
		//  - backed: nodes that are known to exist, i.e. registered with k8s but not started yet (NotStarted), or
		//    instances that came up on the cloud provider side without errors but haven't registered yet (Unregistered).
		//  - unbacked: the remaining delta between the target size and the existing nodes, not backed by any instance.
		// Backed nodes are always counted as upcoming. They are real nodes that are expected to become ready soon, and
		// they need to be counted regardless of in-memory state (scale-up requests and backoff are lost on restart).
		// Otherwise, a CA restart during node startup would trigger a duplicate scale-up, and expose NotStarted nodes
		// to scale-down.
		backedNodes := min(len(readiness.NotStarted)+len(readiness.Unregistered), newNodes)
		// Don't count the unbacked delta for node groups that have no active scale-up request (the request was removed
		// after instance creation failure or timeout) or are backed off. Otherwise, fake upcoming nodes injected into
		// the cluster snapshot will make unschedulable pods appear schedulable, preventing ScaleUp from ever being
		// called and considering alternative node groups.
		if unbackedNodes := newNodes - backedNodes; unbackedNodes > 0 {
			if _, hasScaleUpRequest := csr.scaleUpRequests[id]; !hasScaleUpRequest {
				logger.V(4).Info("Skipping unbacked upcoming nodes for node group: no active scale-up request", "nodeCount", unbackedNodes, "backedNodeCount", backedNodes, "nodeGroupId", id)
			} else {
				backoffChecks = append(backoffChecks, pendingUpcomingBackoffCheck{
					nodeGroup:     nodeGroup,
					newNodes:      newNodes,
					backedNodes:   backedNodes,
					unbackedNodes: unbackedNodes,
					notStarted:    readiness.NotStarted,
				})
				continue
			}
		}
		if backedNodes <= 0 {
			continue
		}
		upcomingCounts[id] = backedNodes
		// newNodes should include instances that have registered with k8s but aren't ready yet, instances that came up on the cloud provider side
		// but haven't registered with k8s yet, and instances that haven't even come up on the cloud provider side yet (but are reflected in the target
		// size). The first category is categorized as NotStarted in readiness, the other two aren't registered with k8s, so they shouldn't be
		// included.
		registeredNodeNames[id] = readiness.NotStarted
	}
	return backoffChecks
}

// calculateUpcomingNodesInNodeGroup calculates how many upcoming Nodes there are in a given NodeGroup, based on the provided CSR tracking
// objects for the NodeGroup.
func calculateUpcomingNodesInNodeGroup(ngReadiness Readiness, ngAcceptableRange acceptableRange) int {
	return ngAcceptableRange.currentTarget - (len(ngReadiness.Ready) + len(ngReadiness.Unready) + len(ngReadiness.Suspended) + len(ngReadiness.LongUnregistered))
}

// GetAutoscaledNodesCount calculates and returns the actual and the target number of nodes
// belonging to autoscaled node groups in the cluster.
func (csr *ClusterStateRegistry) GetAutoscaledNodesCount() (currentSize, targetSize int) {
	csr.Lock()
	defer csr.Unlock()

	obs := csr.latestObservation()
	for _, accRange := range csr.acceptableRanges {
		targetSize += accRange.currentTarget
	}
	if obs != nil {
		for _, readiness := range obs.PerNodeGroupReadiness {
			currentSize += len(readiness.Registered) - len(readiness.NotStarted)
		}
	}
	return currentSize, targetSize
}

// To be executed under a lock.
func (csr *ClusterStateRegistry) handleInstanceCreationErrors(ctx context.Context, currentTime time.Time, obs *observer.Observation) []failedScaleUp {
	if obs == nil {
		return nil
	}
	var failedScaleUps []failedScaleUp
	for _, nodeGroup := range obs.RunningNodeGroups {
		failedScaleUps = append(failedScaleUps, csr.handleInstanceCreationErrorsForNodeGroup(ctx, nodeGroup,
			obs.Instances[nodeGroup.Id()],
			obs.PreviousInstances[nodeGroup.Id()],
			obs,
			currentTime)...)
	}
	return failedScaleUps
}

func (csr *ClusterStateRegistry) handleInstanceCreationErrorsForNodeGroup(
	ctx context.Context,
	nodeGroup cloudprovider.NodeGroup,
	currentInstances []cloudprovider.Instance,
	previousInstances []cloudprovider.Instance,
	obs *observer.Observation,
	currentTime time.Time) []failedScaleUp {

	logger := klog.FromContext(ctx)
	var failedScaleUps []failedScaleUp
	_, currentUniqueErrorMessagesForErrorCode, currentErrorCodeToInstance := csr.buildInstanceToErrorCodeMappings(currentInstances)
	previousInstanceToErrorCode, _, _ := csr.buildInstanceToErrorCodeMappings(previousInstances)

	for errorCode, instances := range currentErrorCodeToInstance {
		if len(instances) > 0 {
			logger.V(4).Info("Found instances with errorCode in nodeGroup", "instancesCount", len(instances), "errorCode", errorCode, "nodeGroupId", nodeGroup.Id())
		}
	}

	// If node group is scaling up and there are new node-create requests which cannot be satisfied because of
	// out-of-resources errors we:
	//  - emit event
	//  - alter the scale-up
	//  - increase scale-up failure metric
	//  - backoff the node group
	for errorCode, instances := range currentErrorCodeToInstance {
		unseenInstanceIds := make([]string, 0)
		for _, instance := range instances {
			if _, seen := previousInstanceToErrorCode[instance.Id]; !seen {
				unseenInstanceIds = append(unseenInstanceIds, instance.Id)
			}
		}
		logger.V(1).Info("Failed adding nodes to group", "instancesCount", len(instances), "previouslyUnseenInstancesCount", len(unseenInstanceIds), "nodeGroupId", nodeGroup.Id(), "errorCode", errorCode, "errorMessages", currentUniqueErrorMessagesForErrorCode[errorCode])
		if len(unseenInstanceIds) > 0 && csr.isNodeGroupScalingUpLocked(ctx, nodeGroup.Id(), obs) {
			csr.logRecorder.Eventf(
				apiv1.EventTypeWarning,
				"ScaleUpFailed",
				"Failed adding %v nodes to group %v due to %v; source errors: %v",
				len(unseenInstanceIds),
				nodeGroup.Id(),
				errorCode,
				csr.buildErrorMessageEventString(currentUniqueErrorMessagesForErrorCode[errorCode]))
			// Decrease the scale up request by the number of deleted nodes
			csr.registerOrUpdateScaleUpLocked(nodeGroup, -len(unseenInstanceIds), currentTime, 0)
			failedScaleUps = append(failedScaleUps, failedScaleUp{
				nodeGroup: nodeGroup,
				delta:     len(unseenInstanceIds),
				errorInfo: cloudprovider.InstanceErrorInfo{
					ErrorClass:   errorCode.class,
					ErrorCode:    errorCode.code,
					ErrorMessage: csr.buildErrorMessageEventString(currentUniqueErrorMessagesForErrorCode[errorCode]),
				},
			})
		}
	}
	return failedScaleUps
}

func (csr *ClusterStateRegistry) buildErrorMessageEventString(uniqErrorMessages []string) string {
	var sb strings.Builder
	maxErrors := 3
	for i, errorMessage := range uniqErrorMessages {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(errorMessage)

	}
	if len(uniqErrorMessages) > maxErrors {
		sb.WriteString(", ...")
	}
	return sb.String()
}

type errorCode struct {
	code  string
	class cloudprovider.InstanceErrorClass
}

func (c errorCode) String() string {
	return fmt.Sprintf("%v.%v", c.class, c.code)
}

func (csr *ClusterStateRegistry) buildInstanceToErrorCodeMappings(instances []cloudprovider.Instance) (instanceToErrorCode map[string]errorCode, uniqueErrorMessagesForErrorCode map[errorCode][]string, errorCodeToInstance map[errorCode][]cloudprovider.Instance) {
	instanceToErrorCode = make(map[string]errorCode)
	uniqueErrorMessagesForErrorCode = make(map[errorCode][]string)
	errorCodeToInstance = make(map[errorCode][]cloudprovider.Instance)

	uniqErrorMessagesForErrorCodeTmp := make(map[errorCode]map[string]bool)
	for _, instance := range instances {
		if instance.Status != nil && instance.Status.State == cloudprovider.InstanceCreating && instance.Status.ErrorInfo != nil {
			errorInfo := instance.Status.ErrorInfo
			errorCode := errorCode{errorInfo.ErrorCode, errorInfo.ErrorClass}

			if _, found := uniqErrorMessagesForErrorCodeTmp[errorCode]; !found {
				uniqErrorMessagesForErrorCodeTmp[errorCode] = make(map[string]bool)
			}
			instanceToErrorCode[instance.Id] = errorCode
			uniqErrorMessagesForErrorCodeTmp[errorCode][errorInfo.ErrorMessage] = true
			errorCodeToInstance[errorCode] = append(errorCodeToInstance[errorCode], instance)
		}
	}

	for errorCode, uniqueErrorMessages := range uniqErrorMessagesForErrorCodeTmp {
		for errorMessage := range uniqueErrorMessages {
			uniqueErrorMessagesForErrorCode[errorCode] = append(uniqueErrorMessagesForErrorCode[errorCode], errorMessage)
		}
	}

	return
}

// GetCreatedNodesWithErrors returns a map from node group id to list of nodes which reported a create error.
func (csr *ClusterStateRegistry) GetCreatedNodesWithErrors() map[string][]*apiv1.Node {
	return csr.latestObservation().CreatedNodesWithErrors()
}

// RefreshCloudProviderNodeInstancesCache refreshes cloud provider node instances cache.
func (csr *ClusterStateRegistry) RefreshCloudProviderNodeInstancesCache() {
	if csr.observer != nil {
		csr.observer.RefreshNodeInstancesCache(context.TODO())
	}
}

// InvalidateNodeInstancesCacheEntry removes a node group from the cloud provider node instances cache.
func (csr *ClusterStateRegistry) InvalidateNodeInstancesCacheEntry(ctx context.Context, nodeGroup cloudprovider.NodeGroup) {
	if csr.observer != nil {
		csr.observer.InvalidateNodeInstancesCacheEntry(ctx, nodeGroup)
	}
}

// FakeNode creates a fake node with Name and ProviderID populated and FakeNodeReasonAnnotation added.
func FakeNode(instance cloudprovider.Instance, reason string) *apiv1.Node {
	return observer.FakeNode(instance, reason)
}

// GetScaleUpFailures returns the scale-up failures map.
func (csr *ClusterStateRegistry) GetScaleUpFailures() map[string][]scaleupfailures.Record {
	return csr.scaleUpFailures.Get()
}

// GetPerNodeGroupReadiness returns a cloned copy of the perNodeGroupReadiness map and its Readiness slices.
func (csr *ClusterStateRegistry) GetPerNodeGroupReadiness() map[string]Readiness {
	obs := csr.latestObservation()
	if obs == nil {
		return make(map[string]Readiness)
	}
	result := make(map[string]Readiness, len(obs.PerNodeGroupReadiness))
	for ngID, readiness := range obs.PerNodeGroupReadiness {
		result[ngID] = readiness.Clone()
	}
	return result
}

func truncateIfExceedMaxLength(s string, maxLength int) string {
	if len(s) <= maxLength {
		return s
	}
	untrancatedLen := maxLength - len(messageTrancated)
	if untrancatedLen < 0 {
		return s[:maxLength]
	}
	return s[:untrancatedLen] + messageTrancated
}
