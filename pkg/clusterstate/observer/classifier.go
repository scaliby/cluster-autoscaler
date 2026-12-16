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
	"time"

	apiv1 "k8s.io/api/core/v1"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
)

const suspendedNodeCondition = "Suspended"

// registeredNodeState represents the classification of a Kubernetes-registered node.
type registeredNodeState int

const (
	registeredDeleted registeredNodeState = iota
	registeredSuspended
	registeredReady
	registeredNotStarted
	registeredUnready
)

// isSuspendedNode reports whether the node has the Suspended=True condition.
func isSuspendedNode(node *apiv1.Node) bool {
	if node == nil {
		return false
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == suspendedNodeCondition {
			return condition.Status == apiv1.ConditionTrue
		}
	}
	return false
}

// registeredNodeClassificationInput holds parameters for classifyRegisteredNode.
type registeredNodeClassificationInput struct {
	readiness          kube_util.NodeReadiness
	isDeleted          bool
	maxNodeStartupTime time.Duration
	now                time.Time
}

// classifyRegisteredNode classifies a Kubernetes-registered node into its
// readiness/lifecycle state using precedence:
// Deleted > Suspended > Ready > NotStarted > Unready.
func classifyRegisteredNode(node *apiv1.Node, input registeredNodeClassificationInput) registeredNodeState {
	if input.isDeleted {
		return registeredDeleted
	}
	if isSuspendedNode(node) {
		return registeredSuspended
	}
	if input.readiness.Ready {
		return registeredReady
	}
	if node != nil && node.CreationTimestamp.Time.Add(input.maxNodeStartupTime).After(input.now) {
		return registeredNotStarted
	}
	return registeredUnready
}

type registeredNodeInput struct {
	node               *apiv1.Node
	nodeGroupID        string
	readiness          kube_util.NodeReadiness
	maxNodeStartupTime time.Duration
	isDeleted          bool
}

type unregisteredNodeInput struct {
	node                 UnregisteredNode
	nodeGroupID          string
	maxNodeProvisionTime time.Duration
}

func classifyNodes(registered []registeredNodeInput, unregistered []unregisteredNodeInput, currentTime time.Time) (perNodeGroup map[string]Readiness, total Readiness) {
	perNodeGroup = make(map[string]Readiness)
	total = Readiness{Time: currentTime}

	addRegistered := func(current Readiness, name string, state registeredNodeState, reason kube_util.NodeNotReadyReason) Readiness {
		current.Registered = append(current.Registered, name)
		switch state {
		case registeredDeleted:
			current.Deleted = append(current.Deleted, name)
		case registeredSuspended:
			current.Suspended = append(current.Suspended, name)
		case registeredReady:
			current.Ready = append(current.Ready, name)
		case registeredNotStarted:
			current.NotStarted = append(current.NotStarted, name)
		case registeredUnready:
			current.Unready = append(current.Unready, name)
			if reason == kube_util.ResourceUnready {
				current.ResourceUnready = append(current.ResourceUnready, name)
			}
		}
		return current
	}

	for _, in := range registered {
		if in.node == nil {
			continue
		}
		state := classifyRegisteredNode(in.node, registeredNodeClassificationInput{
			readiness:          in.readiness,
			isDeleted:          in.isDeleted,
			maxNodeStartupTime: in.maxNodeStartupTime,
			now:                currentTime,
		})
		if in.nodeGroupID != "" {
			perNodeGroup[in.nodeGroupID] = addRegistered(perNodeGroup[in.nodeGroupID], in.node.Name, state, in.readiness.Reason)
		}
		total = addRegistered(total, in.node.Name, state, in.readiness.Reason)
	}

	for _, in := range unregistered {
		if in.node.Node == nil {
			continue
		}
		if in.node.UnregisteredSince.Add(in.maxNodeProvisionTime).Before(currentTime) {
			if in.nodeGroupID != "" {
				perNgCopy := perNodeGroup[in.nodeGroupID]
				perNgCopy.LongUnregistered = append(perNgCopy.LongUnregistered, in.node.Node.Name)
				perNodeGroup[in.nodeGroupID] = perNgCopy
			}
			total.LongUnregistered = append(total.LongUnregistered, in.node.Node.Name)
		} else {
			if in.nodeGroupID != "" {
				perNgCopy := perNodeGroup[in.nodeGroupID]
				perNgCopy.Unregistered = append(perNgCopy.Unregistered, in.node.Node.Name)
				perNodeGroup[in.nodeGroupID] = perNgCopy
			}
			total.Unregistered = append(total.Unregistered, in.node.Node.Name)
		}
	}

	for ngID, ngReadiness := range perNodeGroup {
		ngReadiness.Time = currentTime
		perNodeGroup[ngID] = ngReadiness
	}

	return perNodeGroup, total
}
