package nodegroup

import (
	"context"
	"fmt"
	"sort"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	srapi "github.com/StarRocks/starrocks-kubernetes-operator/pkg/apis/starrocks/v1"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/load"
)

// Reasons of the UpToDate condition.
const (
	// ReasonNotDeployed: the group has no StatefulSet yet.
	ReasonNotDeployed = "NotDeployed"
	// ReasonWaitingForCluster: the cluster has a new image and has not finished rolling it out. The group
	// stays on the image it runs.
	ReasonWaitingForCluster = "WaitingForCluster"
	// ReasonWaitingForGroups: the cluster runs the new image, and a node group of an earlier upgrade wave has
	// not finished rolling it out. The group stays on the image it runs.
	ReasonWaitingForGroups = "WaitingForGroups"
	// ReasonUpgrading: the group is replacing its pods with pods that run the new image.
	ReasonUpgrading = "Upgrading"
	// ReasonRolling: the group is replacing its pods for a change other than the image.
	ReasonRolling = "Rolling"
	// ReasonUpToDate: every pod runs the image of the cluster and the current spec.
	ReasonUpToDate = "UpToDate"
)

// Events of an upgrade.
const (
	EventUpgradeWaiting   = "UpgradeWaiting"
	EventUpgradeStarted   = "UpgradeStarted"
	EventUpgradeCompleted = "UpgradeCompleted"
)

// A node group never chooses its image: it takes the tag of its cluster. An upgrade therefore has one
// trigger, a new image on the StarRocksCluster, and one order: the cluster first, its node groups after it.
//
// The cluster going first makes it the canary of its node groups. A node group moves to a new image only
// after every component of the cluster (FE, BE, CN) runs its new image on all of its pods and all of them
// are ready. An image that does not start therefore stops at the cluster and never reaches a node group.
//
// The node groups of a cluster then upgrade in the order of spec.upgradeWave, the lowest wave first. No node
// group knows the order as a whole: each one looks at the node groups of the lower waves and starts when all
// of them run the new image and are ready. Node groups of the same wave upgrade together, which is what all
// of them do when none sets a wave.
//
// While a node group waits it keeps running, on the image it has. Everything else in its spec, its number
// of replicas included, is still applied.

// clusterComponent is one component of a cluster, as the upgrade of a node group sees it.
type clusterComponent struct {
	name  string
	image string
	spec  srapi.SpecInterface
}

func clusterComponents(cluster *srapi.StarRocksCluster) []clusterComponent {
	var components []clusterComponent
	if spec := cluster.Spec.StarRocksFeSpec; spec != nil {
		components = append(components, clusterComponent{name: "FE", image: spec.Image, spec: spec})
	}
	if spec := cluster.Spec.StarRocksBeSpec; spec != nil {
		components = append(components, clusterComponent{name: "BE", image: spec.Image, spec: spec})
	}
	if spec := cluster.Spec.StarRocksCnSpec; spec != nil {
		components = append(components, clusterComponent{name: "CN", image: spec.Image, spec: spec})
	}
	return components
}

// clusterRolledOut reports whether every component of the cluster runs the image of its spec on all of its
// pods, and all of them are ready. When it does not, message names the first component that is behind.
//
// A change of the cluster reaches this controller and the cluster controller at the same time, so a
// StatefulSet of the cluster can still describe the old image, fully rolled out. Its image is therefore
// compared with the spec of the cluster before its status is trusted.
func clusterRolledOut(ctx context.Context, k8sClient client.Client,
	cluster *srapi.StarRocksCluster) (done bool, message string, err error) {
	for _, component := range clusterComponents(cluster) {
		var sts appsv1.StatefulSet
		key := types.NamespacedName{Namespace: cluster.Namespace, Name: load.Name(cluster.Name, component.spec)}
		if err = k8sClient.Get(ctx, key, &sts); apierrors.IsNotFound(err) {
			return false, fmt.Sprintf("the %s of cluster %s is not deployed yet", component.name, cluster.Name), nil
		} else if err != nil {
			return false, "", err
		}
		if mainImage(sts.Spec.Template.Spec.Containers, component.spec) != component.image {
			return false, fmt.Sprintf("the %s of cluster %s has not started to roll out image %s",
				component.name, cluster.Name, component.image), nil
		}
		if ok, progress := statefulSetRolledOut(&sts); !ok {
			return false, fmt.Sprintf("the %s of cluster %s is rolling out image %s: %s",
				component.name, cluster.Name, component.image, progress), nil
		}
	}
	return true, "", nil
}

// statefulSetRolledOut reports whether every pod of a StatefulSet runs its current template and is ready.
// It reads UpdatedReplicas and not CurrentRevision: a StatefulSet that runs OnDelete, as the FE does during
// a leader-aware upgrade, does not always move CurrentRevision forward.
func statefulSetRolledOut(sts *appsv1.StatefulSet) (done bool, progress string) {
	if sts.DeletionTimestamp != nil {
		return false, "its StatefulSet is being recreated"
	}
	if sts.Status.ObservedGeneration < sts.Generation {
		return false, "its StatefulSet has not been observed yet"
	}
	replicas := sts.Status.Replicas
	if sts.Spec.Replicas != nil {
		replicas = *sts.Spec.Replicas
	}
	if sts.Status.UpdatedReplicas < replicas {
		return false, fmt.Sprintf("%d of %d pods run it", sts.Status.UpdatedReplicas, replicas)
	}
	if sts.Status.ReadyReplicas < replicas {
		return false, fmt.Sprintf("%d of %d pods are ready", sts.Status.ReadyReplicas, replicas)
	}
	return true, ""
}

// earlierWavesRolledOut reports whether every node group of the cluster in a lower upgrade wave than group
// runs the image the cluster asks for on all of its pods, and all of them are ready. When one does not,
// message names the first of them, by wave and then by name.
//
// It reads the StatefulSet of a node group and not its status, for the reason clusterRolledOut does: right
// after the image of the cluster changed, the status of a node group still describes the old image as up to
// date. A node group with nothing to upgrade is not waited for: one that is being deleted, one whose image
// cannot be resolved, and one that has no StatefulSet.
func (c *Controller) earlierWavesRolledOut(ctx context.Context, cluster *srapi.StarRocksCluster,
	group *srapi.StarRocksNodeGroup) (done bool, message string, err error) {
	if group.Spec.UpgradeWave <= 0 {
		return true, "", nil
	}
	var groups srapi.StarRocksNodeGroupList
	if err = c.Client.List(ctx, &groups, client.InNamespace(group.Namespace)); err != nil {
		return false, "", err
	}
	earlier := groups.Items[:0]
	for i := range groups.Items {
		other := &groups.Items[i]
		if other.Spec.StarRocksCluster == group.Spec.StarRocksCluster && other.Spec.UpgradeWave < group.Spec.UpgradeWave &&
			other.DeletionTimestamp == nil {
			earlier = append(earlier, *other)
		}
	}
	sort.Slice(earlier, func(i, j int) bool {
		if earlier[i].Spec.UpgradeWave != earlier[j].Spec.UpgradeWave {
			return earlier[i].Spec.UpgradeWave < earlier[j].Spec.UpgradeWave
		}
		return earlier[i].Name < earlier[j].Name
	})

	for i := range earlier {
		other := &earlier[i]
		image, imageErr := ResolveImage(cluster, other)
		if imageErr != nil {
			continue
		}
		var sts appsv1.StatefulSet
		key := types.NamespacedName{Namespace: other.Namespace, Name: StatefulSetName(other)}
		if err = c.Client.Get(ctx, key, &sts); apierrors.IsNotFound(err) {
			continue
		} else if err != nil {
			return false, "", err
		}
		if !metav1.IsControlledBy(&sts, other) {
			continue
		}
		if mainImage(sts.Spec.Template.Spec.Containers, emptySpec(other.Spec.Role)) != image {
			return false, fmt.Sprintf("node group %s of upgrade wave %d has not started to roll out image %s",
				other.Name, other.Spec.UpgradeWave, image), nil
		}
		if ok, progress := statefulSetRolledOut(&sts); !ok {
			return false, fmt.Sprintf("node group %s of upgrade wave %d is rolling out image %s: %s",
				other.Name, other.Spec.UpgradeWave, image, progress), nil
		}
	}
	return true, "", nil
}

// mainImage returns the image of the StarRocks container of a pod: the container named after the component,
// or the first one.
func mainImage(containers []corev1.Container, spec srapi.SpecInterface) string {
	name := load.Labels("", spec)[srapi.ComponentLabelKey]
	for i := range containers {
		if containers[i].Name == name {
			return containers[i].Image
		}
	}
	if len(containers) > 0 {
		return containers[0].Image
	}
	return ""
}

// runningImage returns the image the StatefulSet of the group is set to, and "" when the group has none.
func (c *Controller) runningImage(ctx context.Context, group *srapi.StarRocksNodeGroup, comp *component) (string, error) {
	var sts appsv1.StatefulSet
	key := types.NamespacedName{Namespace: group.Namespace, Name: comp.statefulSetName()}
	if err := c.Client.Get(ctx, key, &sts); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(&sts, group) {
		return "", nil
	}
	return mainImage(sts.Spec.Template.Spec.Containers, comp.spec), nil
}

// upgradeState is what Sync decided about the image of a group in one reconcile.
type upgradeState struct {
	// running is the image of the StatefulSet before this reconcile, "" when there was none.
	running string
	// target is the image the cluster asks for.
	target string
	// waitingFor says why the group stays on running although target differs; "" when it does not wait.
	waitingFor string
	// waitingReason is the reason reported while the group waits: ReasonWaitingForCluster or
	// ReasonWaitingForGroups.
	waitingReason string
}

// wait keeps the group on the image it runs.
func (u *upgradeState) wait(reason, message string) {
	u.waitingReason, u.waitingFor = reason, message
}

// started reports whether this reconcile moved the StatefulSet from one image to another.
func (u *upgradeState) started() bool {
	return u.running != "" && u.running != u.target && u.waitingFor == ""
}

// planUpgrade compares the image the group runs with the image its cluster asks for. When they differ and
// the cluster, or a node group of an earlier upgrade wave, has not finished its own rollout, the group is
// kept on the image it runs: comp is changed to say so, and everything else in it is still applied.
func (c *Controller) planUpgrade(ctx context.Context, cluster *srapi.StarRocksCluster, group *srapi.StarRocksNodeGroup,
	comp *component) (*upgradeState, error) {
	state := &upgradeState{target: comp.image}
	var err error
	if state.running, err = c.runningImage(ctx, group, comp); err != nil {
		return nil, err
	}
	if state.running == "" || state.running == state.target {
		return state, nil
	}
	reason := ReasonWaitingForCluster
	done, message, err := clusterRolledOut(ctx, c.Client, cluster)
	if err == nil && done {
		reason = ReasonWaitingForGroups
		done, message, err = c.earlierWavesRolledOut(ctx, cluster, group)
	}
	if err != nil {
		return nil, err
	}
	if !done {
		state.wait(reason, message)
		comp.setImage(state.running)
	}
	return state, nil
}

// setImage makes the component run image.
func (c *component) setImage(image string) {
	c.image = image
	if c.cnSpec != nil {
		c.cnSpec.Image = image
	}
	if c.feSpec != nil {
		c.feSpec.Image = image
	}
}

// reportUpgrade writes the UpToDate condition and the images of the status, and records an event when the
// upgrade of the group moves from one step to the next. It runs after observe has counted the pods.
func (c *Controller) reportUpgrade(group *srapi.StarRocksNodeGroup, state *upgradeState, pods []corev1.Pod, rolledOut bool) {
	status := &group.Status
	status.TargetImage = state.target
	status.Image = state.running
	if state.waitingFor == "" {
		status.Image = state.target
	}

	previous := ""
	if condition := meta.FindStatusCondition(status.Conditions, srapi.NodeGroupUpToDate); condition != nil {
		previous = condition.Reason
	}
	reason, message := upgradeReason(group, state, pods, rolledOut)
	setCondition(group, srapi.NodeGroupUpToDate, reason == ReasonUpToDate, reason, message)

	switch {
	case state.waitingFor != "" && previous != reason:
		c.Recorder.Eventf(group, corev1.EventTypeNormal, EventUpgradeWaiting,
			"cluster %s moves to image %s; %s", group.Spec.StarRocksCluster, state.target, message)
	case state.started():
		c.Recorder.Eventf(group, corev1.EventTypeNormal, EventUpgradeStarted,
			"cluster %s and the earlier upgrade waves have finished their rollout: the group moves from image %s to %s",
			group.Spec.StarRocksCluster, state.running, state.target)
	case previous == ReasonUpgrading && (reason == ReasonUpToDate || reason == ReasonRolling):
		c.Recorder.Eventf(group, corev1.EventTypeNormal, EventUpgradeCompleted, "every pod runs image %s", state.target)
	}
}

// upgradeReason returns the reason and the message of the UpToDate condition.
func upgradeReason(group *srapi.StarRocksNodeGroup, state *upgradeState, pods []corev1.Pod, rolledOut bool) (reason, message string) {
	desired := desiredReplicas(group)
	onTarget := 0
	for i := range pods {
		if mainImage(pods[i].Spec.Containers, emptySpec(group.Spec.Role)) == state.target {
			onTarget++
		}
	}

	switch {
	case state.waitingFor != "":
		return state.waitingReason, fmt.Sprintf("the group stays on image %s: %s", state.running, state.waitingFor)
	case onTarget < len(pods) || (state.started() && !rolledOut):
		return ReasonUpgrading, fmt.Sprintf("%d of %d pods run image %s", onTarget, len(pods), state.target)
	case group.Status.Replicas == 0 && desired > 0:
		return ReasonNotDeployed, "the group runs no pods yet"
	case !rolledOut:
		return ReasonRolling, fmt.Sprintf("%d of %d pods run the current spec", group.Status.UpdatedReplicas, desired)
	}
	return ReasonUpToDate, fmt.Sprintf("every pod runs image %s", state.target)
}
