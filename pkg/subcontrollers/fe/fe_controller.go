/*
Copyright 2021-present, StarRocks Inc.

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

package fe

import (
	"context"
	"fmt"
	"reflect"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	srapi "github.com/StarRocks/starrocks-kubernetes-operator/pkg/apis/starrocks/v1"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/common/log"
	rutils "github.com/StarRocks/starrocks-kubernetes-operator/pkg/common/resource_utils"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/load"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/templates/object"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/templates/pod"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/templates/service"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/templates/statefulset"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/subcontrollers"
)

type FeController struct {
	Client   client.Client
	Recorder record.EventRecorder

	// NewFrontendsQuerier builds the SHOW FRONTENDS client used by the leader-aware upgrade. nil means
	// the MySQL implementation; tests inject a fake.
	NewFrontendsQuerier NewFrontendsQuerierFunc
}

// New construct a FeController.
func New(k8sClient client.Client, recorderFor subcontrollers.GetEventRecorderForFunc) *FeController {
	controller := &FeController{
		Client: k8sClient,
	}
	controller.Recorder = recorderFor(controller.GetControllerName())
	return controller
}

func (fc *FeController) GetControllerName() string {
	return "feController"
}

// SyncCluster starRocksCluster spec to fe statefulset and service.
func (fc *FeController) SyncCluster(ctx context.Context, src *srapi.StarRocksCluster) error {
	logger := logr.FromContextOrDiscard(ctx).WithName(fc.GetControllerName()).WithValues(log.ActionKey, log.ActionSyncCluster)
	ctx = logr.NewContext(ctx, logger)
	if src.Spec.StarRocksFeSpec == nil {
		logger.Info("src.Spec.StarRocksFeSpec == nil, skip sync fe")
		return nil
	}

	var err error
	defer func() {
		// we do not record an event if the error is nil, because this will cause too many events to be recorded.
		if err != nil {
			fc.Recorder.Event(src, corev1.EventTypeWarning, "SyncFeFailed", err.Error())
		}
	}()

	feSpec := src.Spec.StarRocksFeSpec
	if err = fc.Validating(feSpec); err != nil {
		return err
	}

	// get the fe configMap for resolve ports
	logger.V(log.DebugLevel).Info("get fe configMap to resolve ports", "ConfigMapInfo", feSpec.ConfigMapInfo)
	feConfig, err := GetFEConfig(ctx, fc.Client, feSpec, src.Namespace)
	if err != nil {
		logger.Error(err, "get fe config failed", "ConfigMapInfo", feSpec.ConfigMapInfo)
		return err
	}

	// generate new fe service.
	logger.V(log.DebugLevel).Info("build fe service", "StarRocksCluster", src)
	object := object.NewFromCluster(src)
	defaultLabels := load.Labels(src.Name, feSpec)
	svc := rutils.BuildExternalService(object, feSpec, feConfig, load.Selector(src.Name, feSpec), defaultLabels)
	searchServiceName := service.SearchServiceName(src.Name, feSpec)
	internalService := service.MakeSearchService(searchServiceName, &svc, []corev1.ServicePort{
		{
			Name:        "query-port",
			Port:        rutils.GetPort(feConfig, rutils.QUERY_PORT),
			TargetPort:  intstr.FromInt(int(rutils.GetPort(feConfig, rutils.QUERY_PORT))),
			AppProtocol: func() *string { mysql := "mysql"; return &mysql }(),
		},
	}, defaultLabels)

	podTemplateSpec, err := fc.buildPodTemplate(ctx, src, feConfig)
	if err != nil {
		logger.Error(err, "build pod template failed")
		return err
	}
	expectSts := statefulset.MakeStatefulset(object, feSpec, podTemplateSpec)

	drSpec := src.Spec.DisasterRecovery
	drStatus := src.Status.DisasterRecoveryStatus
	shouldEnterDRMode, queryPort := ShouldEnterDisasterRecoveryMode(drSpec, drStatus, feConfig)

	// When the operator orders pod replacement itself (see fe_leader_aware_upgrade.go), the StatefulSet
	// runs OnDelete and any updateStrategy from the CR is overridden. Disaster recovery rewrites the pod
	// template itself and runs a single FE, so it keeps the CR's strategy and the ordered rollout stays
	// out of its way.
	leaderAwareUpgrade := LeaderAwareUpgradeEnabled() && !shouldEnterDRMode
	if err = PrepareLeaderAwareUpgrade(ctx, fc.Client, &expectSts, leaderAwareUpgrade); err != nil {
		logger.Error(err, "switch fe statefulset to OnDelete failed")
		return err
	}

	if shouldEnterDRMode {
		logger.Info("should enter disaster recovery mode")
		if drStatus == nil {
			drStatus = srapi.NewDisasterRecoveryStatus(drSpec.Generation)
			src.Status.DisasterRecoveryStatus = drStatus
		}
		if err = EnterDisasterRecoveryMode(ctx, fc.Client, src, &expectSts, queryPort); err != nil {
			logger.Error(err, "enter disaster recovery mode failed")
			return err
		}
		logger.Info("deploy statefulset", "statefulset", expectSts)
	}

	if err = k8sutils.ApplyStatefulSet(ctx, fc.Client, &expectSts, shouldEnterDRMode, rutils.StatefulSetDeepEqual); err != nil {
		logger.Error(err, "deploy statefulset failed")
		return err
	}

	if err = k8sutils.PatchPVCVolumeAttributesClass(ctx, fc.Client,
		src.Namespace, expectSts.Name, feSpec.StorageVolumes); err != nil {
		logger.Error(err, "patch PVC volumeAttributesClassName failed")
	}

	if err = fc.RunLeaderAwareUpgrade(ctx, src, &expectSts, feConfig, leaderAwareUpgrade); err != nil {
		logger.Error(err, "leader-aware upgrade failed")
		return err
	}

	if err = k8sutils.ApplyService(ctx, fc.Client, internalService, rutils.ServiceDeepEqual); err != nil {
		logger.Error(err, "deploy search service failed", "internalService", internalService)
		fc.Recorder.Event(src, corev1.EventTypeWarning, "DeployFeFailed", err.Error())
		return err
	}

	if err = fc.applyExternalService(ctx, src, expectSts.Name, &svc); err != nil {
		logger.Error(err, "deploy external service failed", "externalService", svc)
		return err
	}

	return nil
}

// enforceServiceSelector makes the selector of the deployed service exactly the expected one. ApplyService
// merges: it adds the keys of a new selector but keeps a key the operator has no record of having set, which
// is the case for a service created by an earlier version. A selector that keeps both the old and the new key
// selects the FE pods of the cluster only.
func (fc *FeController) enforceServiceSelector(ctx context.Context, expect *corev1.Service) error {
	var actual corev1.Service
	if err := fc.Client.Get(ctx, types.NamespacedName{Namespace: expect.Namespace, Name: expect.Name}, &actual); err != nil {
		return err
	}
	if reflect.DeepEqual(actual.Spec.Selector, expect.Spec.Selector) {
		return nil
	}
	actual.Spec.Selector = expect.Spec.Selector
	return fc.Client.Update(ctx, &actual)
}

// applyExternalService deploys the FE service of the cluster.
func (fc *FeController) applyExternalService(ctx context.Context, src *srapi.StarRocksCluster, stsName string,
	svc *corev1.Service) error {
	if err := fc.selectObservers(ctx, src, stsName, svc); err != nil {
		return err
	}
	if err := k8sutils.ApplyService(ctx, fc.Client, svc, rutils.ServiceDeepEqual); err != nil {
		return err
	}
	return fc.enforceServiceSelector(ctx, svc)
}

// selectObservers moves the selector of the FE service to the label the cluster shares with the observers of
// its node groups, when the cluster asks for it. The service moves only when every FE pod carries the label:
// until then the pods that do not carry it would drop out of the service.
func (fc *FeController) selectObservers(ctx context.Context, src *srapi.StarRocksCluster, stsName string, svc *corev1.Service) error {
	if !srapi.FEServiceIncludesObservers(src) {
		return nil
	}
	total, labeled, err := fc.countFEPods(ctx, src, stsName)
	if err != nil {
		return err
	}
	if total > 0 && labeled == total {
		svc.Spec.Selector = map[string]string{
			srapi.ComponentLabelKey: srapi.DEFAULT_FE,
			srapi.FEServiceLabelKey: src.Name,
		}
	} else if labeled < total && !MayRelabelFE(src) {
		fc.Recorder.Event(src, corev1.EventTypeWarning, "FeServiceNotShared", fmt.Sprintf(
			"annotation %s is ignored: the FE pods must be restarted to share the service, "+
				"and the FE metadata is not on a persistent volume", srapi.FEServiceIncludesObserversAnnotation))
	}
	return nil
}

// countFEPods returns the number of FE pods of the cluster and how many of them carry FEServiceLabelKey.
func (fc *FeController) countFEPods(ctx context.Context, src *srapi.StarRocksCluster, stsName string) (total, labeled int, err error) {
	var podList corev1.PodList
	if err = fc.Client.List(ctx, &podList, client.InNamespace(src.Namespace),
		client.MatchingLabels(load.Selector(src.Name, src.Spec.StarRocksFeSpec))); err != nil {
		return 0, 0, err
	}
	for i := range podList.Items {
		if _, ok := podOrdinal(stsName, podList.Items[i].Name); !ok {
			continue
		}
		total++
		if podList.Items[i].Labels[srapi.FEServiceLabelKey] == src.Name {
			labeled++
		}
	}
	return total, labeled, nil
}

// UpdateClusterStatus update the all resource status about fe.
func (fc *FeController) UpdateClusterStatus(_ context.Context, src *srapi.StarRocksCluster) error {
	// if spec is not exist, status is empty. but before clear status we must clear all resource about be used by ClearCluster.
	feSpec := src.Spec.StarRocksFeSpec
	if feSpec == nil {
		src.Status.StarRocksFeStatus = nil
		return nil
	}

	fs := &srapi.StarRocksFeStatus{
		StarRocksComponentStatus: srapi.StarRocksComponentStatus{
			Phase: srapi.ComponentReconciling,
		},
	}

	if src.Status.StarRocksFeStatus != nil {
		fs = src.Status.StarRocksFeStatus.DeepCopy()
	}

	src.Status.StarRocksFeStatus = fs
	fs.ServiceName = service.ExternalServiceName(src.Name, src.Spec.StarRocksFeSpec)
	statefulSetName := load.Name(src.Name, src.Spec.StarRocksFeSpec)
	fs.ResourceNames = rutils.MergeSlices(fs.ResourceNames, []string{statefulSetName})

	var st appsv1.StatefulSet
	err := fc.Client.Get(context.Background(), types.NamespacedName{Namespace: src.Namespace, Name: statefulSetName}, &st)
	if apierrors.IsNotFound(err) {
		return nil
	} else if err != nil {
		return err
	}

	return subcontrollers.UpdateStatus(&fs.StarRocksComponentStatus, fc.Client,
		src.Namespace, load.Name(src.Name, feSpec), pod.Labels(src.Name, feSpec), subcontrollers.StatefulSetLoadType)
}

// ClearCluster clears resource about fe.
func (fc *FeController) ClearCluster(ctx context.Context, src *srapi.StarRocksCluster) error {
	logger := logr.FromContextOrDiscard(ctx).WithName(fc.GetControllerName()).WithValues(log.ActionKey, log.ActionCluster)
	ctx = logr.NewContext(ctx, logger)

	// if the starrocks is not have fe.
	if src.Status.StarRocksFeStatus == nil {
		return nil
	}

	if src.DeletionTimestamp.IsZero() {
		return nil
	}

	statefulSetName := load.Name(src.Name, src.Spec.StarRocksFeSpec)
	if err := k8sutils.DeleteStatefulset(ctx, fc.Client, src.Namespace, statefulSetName); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "delete statefulset failed", "statefulsetName", statefulSetName)
		return err
	}

	feSpec := src.Spec.StarRocksFeSpec
	searchServiceName := service.SearchServiceName(src.Name, feSpec)
	if err := k8sutils.DeleteService(ctx, fc.Client, src.Namespace, searchServiceName); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "delete search service failed", "searchServiceName", searchServiceName)
		return err
	}
	externalServiceName := service.ExternalServiceName(src.Name, feSpec)
	err := k8sutils.DeleteService(ctx, fc.Client, src.Namespace, externalServiceName)
	if err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "delete external service failed", "externalServiceName", externalServiceName)
		return err
	}

	return nil
}

func (fc *FeController) Validating(feSpec *srapi.StarRocksFeSpec) error {
	for i := range feSpec.StorageVolumes {
		if err := feSpec.StorageVolumes[i].Validate(); err != nil {
			return err
		}
	}
	if err := srapi.ValidUpdateStrategy(feSpec.UpdateStrategy); err != nil {
		return err
	}
	if err := feSpec.GetService().Validate(); err != nil {
		return err
	}
	return nil
}

// CheckFEReady check the fe cluster is ok.
// Note:
// When user upgrade the cluster, and the statefulset controller has not begun to update the statefulset,
// CheckFEReady will use the old status to check whether FE is ready.
func CheckFEReady(ctx context.Context, k8sClient client.Client, clusterNamespace, clusterName string) bool {
	logger := logr.FromContextOrDiscard(ctx)
	endpoints := corev1.Endpoints{}
	serviceName := service.ExternalServiceName(clusterName, (*srapi.StarRocksFeSpec)(nil))
	// 1. wait for FE ready.
	if err := k8sClient.Get(ctx,
		types.NamespacedName{
			Namespace: clusterNamespace,
			Name:      serviceName,
		},
		&endpoints); err != nil {
		logger.Error(err, "get fe service failed", "serviceName", serviceName)
		return false
	}

	// The service may also select the FE observers of node groups, see FEServiceIncludesObserversAnnotation.
	// An observer that is ready does not make the FE of the cluster ready.
	stsName := load.Name(clusterName, (*srapi.StarRocksFeSpec)(nil))
	for _, sub := range endpoints.Subsets {
		for i := range sub.Addresses {
			target := sub.Addresses[i].TargetRef
			if target == nil || target.Kind != "Pod" {
				return true
			}
			// the name must be exactly <statefulset>-<ordinal>: the pods of a node group named
			// <cluster>-fe-x start with the same prefix
			if ordinal, ok := podOrdinal(stsName, target.Name); ok && target.Name == fmt.Sprintf("%s-%d", stsName, ordinal) {
				return true
			}
		}
	}

	return false
}

// CheckFEFullyRolledOut checks if the FE StatefulSet is fully rolled out.
// This is a stricter check than CheckFEReady - it ensures:
// 1. All FE replicas are ready (ReadyReplicas == Replicas)
// 2. StatefulSet revision is complete (UpdateRevision == CurrentRevision)
//
// Use this check before updating BE/CN to ensure a bad FE rollout doesn't cascade
// to other components. If FE is stuck in a bad state, BE/CN updates will be paused.
func CheckFEFullyRolledOut(ctx context.Context, k8sClient client.Client, clusterNamespace, clusterName string) bool {
	logger := logr.FromContextOrDiscard(ctx)

	var sts appsv1.StatefulSet
	stsName := load.Name(clusterName, (*srapi.StarRocksFeSpec)(nil))
	if err := k8sClient.Get(ctx, types.NamespacedName{
		Namespace: clusterNamespace,
		Name:      stsName,
	}, &sts); err != nil {
		logger.Error(err, "get fe statefulset failed", "statefulsetName", stsName)
		return false
	}

	// Check that the StatefulSet controller has observed the current spec. Right
	// after the FE spec is updated, Status still describes the previous generation:
	// ReadyReplicas is unchanged and UpdateRevision still equals CurrentRevision,
	// because the new revision has not been computed yet. Without this guard the
	// checks below pass against stale Status, so CN is synced in the same reconcile
	// that updated FE and both roll at once -- precisely the cascading update
	// waitForFullRollout exists to prevent.
	if sts.Status.ObservedGeneration < sts.Generation {
		logger.Info("FE StatefulSet status has not caught up with the latest spec",
			"generation", sts.Generation,
			"observedGeneration", sts.Status.ObservedGeneration)
		return false
	}

	// Check if all replicas are ready
	if sts.Spec.Replicas != nil && sts.Status.ReadyReplicas < *sts.Spec.Replicas {
		logger.Info("FE StatefulSet not fully ready",
			"readyReplicas", sts.Status.ReadyReplicas,
			"expectedReplicas", *sts.Spec.Replicas)
		return false
	}

	// A StatefulSet that is being deleted is about to be recreated, which happens when its volumes are expanded.
	// Its status still describes the pods it is letting go of, and says nothing about the one that replaces it.
	if sts.DeletionTimestamp != nil {
		logger.Info("FE StatefulSet is being deleted")
		return false
	}

	// Check if revision is fully rolled out. Under the OnDelete strategy the StatefulSet controller never
	// advances CurrentRevision, so the per-pod count is the only signal there.
	if sts.Spec.UpdateStrategy.Type == appsv1.OnDeleteStatefulSetStrategyType {
		if sts.Status.ObservedGeneration < sts.Generation ||
			(sts.Spec.Replicas != nil && sts.Status.UpdatedReplicas < *sts.Spec.Replicas) {
			logger.Info("FE StatefulSet OnDelete update in progress",
				"updateRevision", sts.Status.UpdateRevision,
				"updatedReplicas", sts.Status.UpdatedReplicas)
			return false
		}
		return true
	}
	// UpdatedReplicas is checked as well as the revisions: a StatefulSet recreated to expand its volumes starts
	// with CurrentRevision equal to UpdateRevision while its adopted pods can still run an older revision.
	if sts.Status.UpdateRevision != sts.Status.CurrentRevision ||
		(sts.Spec.Replicas != nil && sts.Status.UpdatedReplicas < *sts.Spec.Replicas) {
		logger.Info("FE StatefulSet rolling update in progress",
			"currentRevision", sts.Status.CurrentRevision,
			"updateRevision", sts.Status.UpdateRevision,
			"updatedReplicas", sts.Status.UpdatedReplicas)
		return false
	}

	return true
}
