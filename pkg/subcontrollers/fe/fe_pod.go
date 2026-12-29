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
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	srapi "github.com/StarRocks/starrocks-kubernetes-operator/pkg/apis/starrocks/v1"
	rutils "github.com/StarRocks/starrocks-kubernetes-operator/pkg/common/resource_utils"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/load"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/templates/pod"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/templates/service"
)

const (
	_metaName             = "fe-meta"
	_logName              = "fe-log"
	_feConfigMountPath    = "/etc/starrocks/fe/conf"
	_envFeConfigMountPath = "CONFIGMAP_MOUNT_PATH"
)

// buildPodTemplate construct the podTemplate for deploy fe.
func (fc *FeController) buildPodTemplate(ctx context.Context, src *srapi.StarRocksCluster,
	config map[string]interface{}) (*corev1.PodTemplateSpec, error) {
	template, err := BuildPodTemplate(src.Name, src.Namespace, src.Name, src.Spec.StarRocksFeSpec, config)
	if err != nil {
		return nil, err
	}
	labeled, err := fc.carriesServiceLabel(ctx, src)
	if err != nil {
		return nil, err
	}
	if labeled {
		template.Labels[srapi.FEServiceLabelKey] = src.Name
	}
	return template, nil
}

// carriesServiceLabel decides whether the FE pods carry FEServiceLabelKey, the label the FE service selects on
// when it also selects the observers of node groups.
//   - A cluster that is being created gets the label from the start: it costs nothing.
//   - A cluster that has the label keeps it.
//   - A cluster that was created without it gets it only when it asks for the shared service, because adding
//     a label restarts the FE, and only when its FE metadata survives that restart.
func (fc *FeController) carriesServiceLabel(ctx context.Context, src *srapi.StarRocksCluster) (bool, error) {
	stsName := load.Name(src.Name, src.Spec.StarRocksFeSpec)
	var sts appsv1.StatefulSet
	err := fc.Client.Get(ctx, types.NamespacedName{Namespace: src.Namespace, Name: stsName}, &sts)
	if err == nil {
		return sts.Spec.Template.Labels[srapi.FEServiceLabelKey] == src.Name || MayRelabelFE(src), nil
	}
	if !apierrors.IsNotFound(err) {
		return false, err
	}
	// There is no StatefulSet, but its pods may have outlived it, e.g. after a delete with --cascade=orphan.
	total, labeled, err := fc.countFEPods(ctx, src, stsName)
	if err != nil {
		return false, err
	}
	return labeled == total || MayRelabelFE(src), nil
}

// HasPersistentMeta reports whether the FE metadata directory is on a volume that outlives the pod: a
// PersistentVolumeClaim or a hostPath. An FE that restarts on an emptyDir comes back with no metadata: a
// follower starts a new, empty cluster and an observer no longer belongs to the cluster it was added to.
func HasPersistentMeta(feSpec *srapi.StarRocksFeSpec) bool {
	metaDir := pod.GetStorageDir(feSpec)
	for i := range feSpec.StorageVolumes {
		volume := &feSpec.StorageVolumes[i]
		mountPath := strings.TrimSuffix(volume.MountPath, "/")
		if metaDir != mountPath && !strings.HasPrefix(metaDir, mountPath+"/") {
			continue
		}
		if volume.CSI != nil {
			return false
		}
		if volume.StorageClassName != nil && (*volume.StorageClassName == srapi.EmptyDir || *volume.StorageClassName == srapi.CSI) {
			return false
		}
		return true
	}
	return false
}

// MayRelabelFE reports whether the operator may add FEServiceLabelKey to FE pods that run without it: the
// cluster asked for the shared service, and its FE metadata is persistent. Adding the label restarts the FE,
// and that must never happen to an FE that would lose its metadata.
func MayRelabelFE(src *srapi.StarRocksCluster) bool {
	return srapi.FEServiceIncludesObservers(src) && src.Spec.StarRocksFeSpec != nil &&
		HasPersistentMeta(src.Spec.StarRocksFeSpec)
}

// BuildPodTemplate constructs the pod template of FE pods.
// prefixName names the pods and their labels: the name of the cluster for its own FE, the name of the node
// group for a group of observers. clusterName is the cluster whose FE service the pods join through.
func BuildPodTemplate(prefixName, namespace, clusterName string, feSpec *srapi.StarRocksFeSpec,
	config map[string]interface{}) (*corev1.PodTemplateSpec, error) {
	metaName := prefixName + "-" + srapi.DEFAULT_FE

	vols, volMounts := pod.MountStorageVolumes(feSpec)
	// add default volume about log, meta if not configure.
	if !k8sutils.HasVolume(vols, _metaName) && !k8sutils.HasMountPath(volMounts, pod.GetStorageDir(feSpec)) {
		vols, volMounts = pod.MountEmptyDirVolume(vols, volMounts, _metaName, pod.GetStorageDir(feSpec), "")
	}
	if !k8sutils.HasVolume(vols, _logName) && !k8sutils.HasMountPath(volMounts, pod.GetLogDir(feSpec)) {
		vols, volMounts = pod.MountEmptyDirVolume(vols, volMounts, _logName, pod.GetLogDir(feSpec), "")
	}

	// mount configmap, secrets to pod if needed
	vols, volMounts = pod.MountConfigMapInfo(vols, volMounts, feSpec.ConfigMapInfo, _feConfigMountPath)
	vols, volMounts = pod.MountConfigMaps(feSpec, vols, volMounts, feSpec.ConfigMaps)
	vols, volMounts = pod.MountSecrets(vols, volMounts, feSpec.Secrets)
	if err := k8sutils.CheckVolumes(vols, volMounts); err != nil {
		return nil, err
	}

	feExternalServiceName := service.ExternalServiceName(clusterName, feSpec)
	envs := pod.Envs(feSpec, config, feExternalServiceName, namespace, feSpec.FeEnvVars)
	httpPort := rutils.GetPort(config, rutils.HTTP_PORT)
	feContainer := corev1.Container{
		Name:            srapi.DEFAULT_FE,
		Image:           feSpec.Image,
		Command:         pod.ContainerCommand(feSpec),
		Args:            pod.ContainerArgs(feSpec),
		Ports:           pod.Ports(feSpec, config),
		Env:             envs,
		Resources:       feSpec.ResourceRequirements,
		VolumeMounts:    volMounts,
		ImagePullPolicy: feSpec.GetImagePullPolicy(),
		StartupProbe:    pod.StartupProbe(feSpec.GetStartupProbeFailureSeconds(), httpPort, pod.HEALTH_API_PATH),
		LivenessProbe:   pod.LivenessProbe(feSpec.GetLivenessProbeFailureSeconds(), httpPort, pod.HEALTH_API_PATH),
		ReadinessProbe:  pod.ReadinessProbe(feSpec.GetReadinessProbeFailureSeconds(), httpPort, pod.HEALTH_API_PATH),
		Lifecycle:       pod.LifeCycle(feSpec.GetLifecycle(), pod.GetPreStopCommand(feSpec)),
		SecurityContext: pod.ContainerSecurityContext(feSpec),
	}
	if pod.GetStarRocksRootPath(feSpec.FeEnvVars) != pod.GetStarRocksDefaultRootPath() {
		feContainer.WorkingDir = pod.GetStarRocksRootPath(feSpec.FeEnvVars)
	}

	if feSpec.ConfigMapInfo.ConfigMapName != "" && feSpec.ConfigMapInfo.ResolveKey != "" {
		feContainer.Env = append(feContainer.Env, corev1.EnvVar{
			Name:  _envFeConfigMountPath,
			Value: _feConfigMountPath,
		})
	}

	podSpec := pod.Spec(feSpec, feContainer, vols)
	annotations := pod.Annotations(feSpec)
	podSpec.SecurityContext = pod.PodSecurityContext(feSpec)
	return &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Name:        metaName,
			Namespace:   namespace,
			Annotations: annotations,
			Labels:      pod.Labels(prefixName, feSpec),
		},
		Spec: podSpec,
	}, nil
}
