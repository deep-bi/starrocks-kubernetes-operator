package fe

import (
	"context"
	"fmt"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/client"

	srapi "github.com/StarRocks/starrocks-kubernetes-operator/pkg/apis/starrocks/v1"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/templates/pod"
)

// GetFEConfig get the fe config from configMap.
// It is not a method of FeController, but BE/CN controller also need to get the config from configMap.
func GetFEConfig(ctx context.Context, client client.Client,
	feSpec *srapi.StarRocksFeSpec, namespace string) (map[string]interface{}, error) {
	return k8sutils.GetConfig(ctx, client, feSpec.ConfigMapInfo,
		feSpec.ConfigMaps, pod.GetConfigDir(feSpec), "fe.conf",
		namespace)
}

// WarehouseExtensionConfigKey is the fe.conf setting that turns on the warehouse extension of the Deep.BI
// builds of StarRocks: https://github.com/deep-bi/starrocks/tree/main/extensions/warehouse
const WarehouseExtensionConfigKey = "enable_warehouse_extension"

// IsWarehouseExtensionEnabled reports whether fe.conf turns on the warehouse extension of the Deep.BI builds
// of StarRocks. An FE that runs it creates warehouses and takes compute nodes into them, as the enterprise FE
// does, but it does not list the multi-warehouse feature in /api/v2/feature. The setting is static, so fe.conf
// is where it is set.
func IsWarehouseExtensionEnabled(config map[string]interface{}) bool {
	val, ok := config[WarehouseExtensionConfigKey]
	return ok && strings.EqualFold(strings.TrimSpace(fmt.Sprint(val)), "true")
}

func IsRunInSharedDataMode(config map[string]interface{}) bool {
	if val := config["run_mode"]; val == nil || !strings.Contains(val.(string), "shared_data") {
		return false
	}
	return true
}
