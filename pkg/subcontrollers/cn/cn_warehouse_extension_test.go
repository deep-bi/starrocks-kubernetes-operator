package cn

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	srapi "github.com/StarRocks/starrocks-kubernetes-operator/pkg/apis/starrocks/v1"
	rutils "github.com/StarRocks/starrocks-kubernetes-operator/pkg/common/resource_utils"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/fake"
)

// A warehouse is deployed on an FE that runs the warehouse extension of the Deep.BI builds of StarRocks:
// fe.conf says so, and the FE is not asked for a multi-warehouse feature it does not list.
func TestSyncWarehouseWithTheWarehouseExtension(t *testing.T) {
	tests := []struct {
		name    string
		feConf  string
		wantErr error
	}{
		{name: "the extension is on", feConf: "run_mode = shared_data\nenable_warehouse_extension = true"},
		{
			name:    "the extension is off, and no FE answers with its features",
			feConf:  "run_mode = shared_data\nenable_warehouse_extension = false",
			wantErr: ErrFailedToGetFeFeatureList,
		},
		{name: "fe.conf does not mention the extension", feConf: "run_mode = shared_data", wantErr: ErrFailedToGetFeFeatureList},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := &srapi.StarRocksCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
				Spec: srapi.StarRocksClusterSpec{
					StarRocksFeSpec: &srapi.StarRocksFeSpec{
						StarRocksComponentSpec: srapi.StarRocksComponentSpec{
							StarRocksLoadSpec: srapi.StarRocksLoadSpec{
								ConfigMapInfo: srapi.ConfigMapInfo{ConfigMapName: "fe-configMap", ResolveKey: "fe.conf"},
							},
						},
					},
				},
			}
			feConfigMap := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "fe-configMap", Namespace: "default"},
				Data:       map[string]string{"fe.conf": tt.feConf},
			}
			warehouse := &srapi.StarRocksWarehouse{
				ObjectMeta: metav1.ObjectMeta{Name: "wh-1", Namespace: "default"},
				Spec: srapi.StarRocksWarehouseSpec{
					StarRocksCluster: "test",
					Template: &srapi.WarehouseComponentSpec{
						StarRocksComponentSpec: srapi.StarRocksComponentSpec{
							StarRocksLoadSpec: srapi.StarRocksLoadSpec{Image: "test.image", Replicas: rutils.GetInt32Pointer(1)},
						},
					},
				},
				Status: srapi.StarRocksWarehouseStatus{WarehouseComponentStatus: &srapi.WarehouseComponentStatus{}},
			}
			ep := &corev1.Endpoints{
				ObjectMeta: metav1.ObjectMeta{Name: "test-fe-service", Namespace: "default"},
				Subsets:    []corev1.EndpointSubset{{Addresses: []corev1.EndpointAddress{{IP: "172.0.0.1"}}}},
			}
			cc := New(fake.NewFakeClient(srapi.Scheme, src, feConfigMap, warehouse, ep), fake.GetEventRecorderFor(nil))

			err := cc.SyncWarehouse(context.Background(), warehouse)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			var sts appsv1.StatefulSet
			require.NoError(t, cc.k8sClient.Get(context.Background(),
				types.NamespacedName{Name: "wh-1-warehouse-cn", Namespace: "default"}, &sts))
			var warehouseEnv string
			for _, env := range sts.Spec.Template.Spec.Containers[0].Env {
				if env.Name == "KUBE_STARROCKS_MULTI_WAREHOUSE" {
					warehouseEnv = env.Value
				}
			}
			require.Equal(t, "wh_1", warehouseEnv)
		})
	}
}

func TestDropWarehouse(t *testing.T) {
	const stsName = "wh1-warehouse-cn"
	refused := errors.New("Cannot drop warehouse wh1: 2 node(s) are registered in it")
	nodes := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"ComputeNodeId", "IP", "HeartbeatPort", "WarehouseName"}).
			AddRow([]byte("1"), []byte("wh1-warehouse-cn-0.wh1-warehouse-cn-search.default.svc.cluster.local"), []byte("9050"), []byte("wh1")).
			AddRow([]byte("2"), []byte("wh1-warehouse-cn-1.wh1-warehouse-cn-search.default.svc.cluster.local"), []byte("9050"), []byte("wh1")).
			AddRow([]byte("3"), []byte("test-cn-0.test-cn-search.default.svc.cluster.local"), []byte("9050"), []byte("default_warehouse")).
			AddRow([]byte("4"), []byte("wh2-warehouse-cn-0.wh2-warehouse-cn-search.default.svc.cluster.local"), []byte("9050"), []byte("wh2"))
	}
	dropNode := func(ordinal string) string {
		return `ALTER SYSTEM DROP COMPUTE NODE "wh1-warehouse-cn-` + ordinal +
			`.wh1-warehouse-cn-search.default.svc.cluster.local:9050" FROM WAREHOUSE wh1`
	}

	t.Run("the FE drops the warehouse with its nodes", func(t *testing.T) {
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		require.NoError(t, err)
		mock.ExpectExec("DROP WAREHOUSE wh1").WillReturnResult(sqlmock.NewResult(0, 0))
		require.NoError(t, (&SQLExecutor{}).DropWarehouse(context.Background(), db, "wh1", stsName))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("the FE refuses while the warehouse has nodes: its pods are dropped first", func(t *testing.T) {
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		require.NoError(t, err)
		mock.ExpectExec("DROP WAREHOUSE wh1").WillReturnError(refused)
		mock.ExpectQuery(ShowComputeNodesStatement).WillReturnRows(nodes())
		mock.ExpectExec(dropNode("0")).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec(dropNode("1")).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("DROP WAREHOUSE wh1").WillReturnResult(sqlmock.NewResult(0, 0))
		require.NoError(t, (&SQLExecutor{}).DropWarehouse(context.Background(), db, "wh1", stsName))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("a node that is not a pod of the warehouse is left alone, and the warehouse stays", func(t *testing.T) {
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		require.NoError(t, err)
		mock.ExpectExec("DROP WAREHOUSE wh1").WillReturnError(refused)
		mock.ExpectQuery(ShowComputeNodesStatement).WillReturnRows(
			sqlmock.NewRows([]string{"ComputeNodeId", "IP", "HeartbeatPort", "WarehouseName"}).
				AddRow([]byte("1"), []byte("10.0.0.7"), []byte("9050"), []byte("wh1")))
		require.ErrorIs(t, (&SQLExecutor{}).DropWarehouse(context.Background(), db, "wh1", stsName), refused)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
