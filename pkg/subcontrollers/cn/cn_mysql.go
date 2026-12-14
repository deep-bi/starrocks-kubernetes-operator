package cn

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/go-logr/logr"
	_ "github.com/go-sql-driver/mysql" // import mysql driver
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/StarRocks/starrocks-kubernetes-operator/cmd/config"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/common/mysqlutil"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils"
	"github.com/StarRocks/starrocks-kubernetes-operator/pkg/k8sutils/templates/object"
)

const (
	ShowComputeNodesStatement = "SHOW COMPUTE NODES"
)

// SQLExecutor is used to execute sql statements.
// Component CN needs to connect to mysql and execute sql statements. E.g.: When StarRocksWarehouse is deleted, the
// related 'DROP WAREHOUSE <name>' statement needs to be executed.
type SQLExecutor struct {
	RootPassword       string
	FeServiceName      string
	FeServiceNamespace string
	FeServicePort      string

	// SSLMode decides whether the connection to FE negotiates TLS; see the SSLMode* constants.
	// It is captured per executor rather than read from the flag at connect time so that tests can
	// exercise each mode without mutating process-wide state.
	SSLMode string
}

// NewSQLExecutor creates a SQLExecutor instance. It will get the root password, fe service name, and fe service port
// from the environment variables of the component CN.
func NewSQLExecutor(ctx context.Context, k8sClient client.Client, namespace, cnSTSName string) (*SQLExecutor, error) {
	rootPassword := ""
	feServiceName := ""
	feServicePort := ""
	logger := logr.FromContextOrDiscard(ctx)

	var sts appsv1.StatefulSet
	if err := k8sClient.Get(ctx,
		types.NamespacedName{
			Namespace: namespace,
			Name:      cnSTSName,
		},
		&sts); err != nil {
		return nil, err
	}

	var err error
	for _, envVar := range sts.Spec.Template.Spec.Containers[0].Env {
		switch envVar.Name {
		case "MYSQL_PWD":
			rootPassword, err = k8sutils.GetEnvVarValue(ctx, k8sClient, namespace, envVar)
			if err != nil {
				logger.Error(err, "failed to get MYSQL_PWD from env vars, use the default password: empty string")
			}
		case "FE_SERVICE_NAME":
			feServiceName, err = k8sutils.GetEnvVarValue(ctx, k8sClient, namespace, envVar)
			if err != nil {
				logger.Error(err, "failed to get FE_SERVICE_NAME from env vars")
				return nil, err
			}
		case "FE_QUERY_PORT":
			feServicePort, err = k8sutils.GetEnvVarValue(ctx, k8sClient, namespace, envVar)
			if err != nil {
				logger.Error(err, "failed to get FE_QUERY_PORT from env vars")
				return nil, err
			}
		}
	}

	// If FE_SERVICE_NAME includes a namespace suffix (e.g. "svc-name.other-ns" for cross-namespace
	// warehouses), extract it so that the MySQL DSN resolves to the correct FE service.
	feServiceNamespace := namespace
	if idx := strings.Index(feServiceName, "."); idx > 0 {
		feServiceNamespace = feServiceName[idx+1:]
		feServiceName = feServiceName[:idx]
	}

	return &SQLExecutor{
		RootPassword:       rootPassword,
		FeServiceName:      feServiceName,
		FeServiceNamespace: feServiceNamespace,
		FeServicePort:      feServicePort,
		SSLMode:            config.FeSslMode,
	}, nil
}

// dsn builds the go-sql-driver DSN for the FE connection. Both ExecuteContext and QueryContext go
// through it so the SSL mode can never be honored by one path and skipped by the other.
func (executor *SQLExecutor) dsn() string {
	return fmt.Sprintf("root:%s@tcp(%s.%s:%s)/%s",
		executor.RootPassword, executor.FeServiceName, executor.FeServiceNamespace,
		executor.FeServicePort, sslModeDSNSuffix(executor.SSLMode))
}

// ExecuteContext sql statements. Every time a SQL statement needs to be executed, a new sql.DB instance will be created.
// This is because SQL statements are executed infrequently.
func (executor *SQLExecutor) ExecuteContext(ctx context.Context, db *sql.DB, statement string) error {
	ctx, cancel := mysqlutil.WithRequestTimeout(ctx)
	defer cancel()

	var err error
	if db == nil {
		db, err = sql.Open("mysql", executor.dsn())
		if err != nil {
			return err
		}
		defer db.Close()
	}

	_, err = db.ExecContext(ctx, statement)
	if err != nil {
		return err
	}

	return nil
}

func (executor *SQLExecutor) QueryContext(ctx context.Context, db *sql.DB, statements string) (*sql.Rows, error) {
	var err error
	if db == nil {
		db, err = sql.Open("mysql", executor.dsn())
		if err != nil {
			return nil, err
		}
		defer db.Close()
	}

	rows, err := db.QueryContext(ctx, statements)
	if err != nil {
		return nil, err
	}

	return rows, nil
}

type ShowComputeNodesResult struct {
	ComputeNodesByWarehouse map[string][]ComputeNode
}

type ComputeNode struct {
	ComputeNodeId string
	FQDN          string
	HeartbeatPort string
	WarehouseName string

	index int // the ordinal parsed from the FQDN, used for sorting; -1 when the host has none
}

func (executor *SQLExecutor) QueryShowComputeNodes(ctx context.Context, db *sql.DB) (*ShowComputeNodesResult, error) {
	ctx, cancel := mysqlutil.WithRequestTimeout(ctx)
	defer cancel()

	rows, err := executor.QueryContext(ctx, db, ShowComputeNodesStatement)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// iterate over the rows
	result := ShowComputeNodesResult{
		ComputeNodesByWarehouse: make(map[string][]ComputeNode),
	}
	for rows.Next() {
		var columns []string
		columns, err = rows.Columns()
		if err != nil {
			return nil, err
		}

		// Create a slice of `interface{}` to hold the values dynamically
		// Note: all data types of fields are sql.RawBytes([]byte)
		values := make([]interface{}, len(columns))
		valuePtrs := make([]interface{}, len(columns))
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		// Scan the row into the slice
		err = rows.Scan(valuePtrs...)
		if err != nil {
			return nil, err
		}

		// Map the values to specific fields based on column names
		computeNode := ComputeNode{}
		for i, col := range columns {
			switch col {
			case "ComputeNodeId":
				computeNode.ComputeNodeId = string(values[i].([]byte))
			case "IP":
				computeNode.FQDN = string(values[i].([]byte))
				firstPart := strings.Split(computeNode.FQDN, ".")[0]
				parts := strings.Split(firstPart, "-")
				indexStr := parts[len(parts)-1]
				// A host without an ordinal is not a pod of a StatefulSet, e.g. a compute node added by hand. It
				// must not fail the query: one such row would stop every stale node from being dropped.
				index, convErr := strconv.Atoi(indexStr)
				if convErr != nil {
					index = -1
				}
				computeNode.index = index
			case "HeartbeatPort":
				computeNode.HeartbeatPort = string(values[i].([]byte))
			case "WarehouseName":
				computeNode.WarehouseName = string(values[i].([]byte))
			}
		}
		result.ComputeNodesByWarehouse[computeNode.WarehouseName] = append(result.ComputeNodesByWarehouse[computeNode.WarehouseName], computeNode)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}

	// the FQDN looks like: kube-starrocks-cn-2.kube-starrocks-cn-search.default.svc.cluster.local,
	// kube-starrocks-cn-1.kube-starrocks-cn-search.default.svc.cluster.local,
	// kube-starrocks-cn-10.kube-starrocks-cn-search.default.svc.cluster.local
	// kube-starrocks-cn-10 should be after kube-starrocks-cn-2 when sorting.
	for _, computeNodes := range result.ComputeNodesByWarehouse {
		sort.Slice(computeNodes, func(i, j int) bool {
			return computeNodes[i].index < computeNodes[j].index
		})
	}

	return &result, nil
}

// ExecuteDropComputeNode drops a compute node from FE.
// FROM WAREHOUSE is omitted when WarehouseName is empty (shared_nothing).
func (executor *SQLExecutor) ExecuteDropComputeNode(ctx context.Context, db *sql.DB, cn ComputeNode) error {
	dropStatement := fmt.Sprintf("ALTER SYSTEM DROP COMPUTE NODE \"%v:%v\"", cn.FQDN, cn.HeartbeatPort)
	if cn.WarehouseName != "" {
		dropStatement += fmt.Sprintf(" FROM WAREHOUSE %v", cn.WarehouseName)
	}
	return executor.ExecuteContext(ctx, db, dropStatement)
}

// podsOfStatefulSet keeps the compute nodes whose host is a pod of the StatefulSet. A compute node registered
// by anything else (another StatefulSet, a node added by hand, a node registered by IP) is not one of them.
func podsOfStatefulSet(computeNodes []ComputeNode, stsName string) []ComputeNode {
	var pods []ComputeNode
	for _, computeNode := range computeNodes {
		podName := strings.Split(computeNode.FQDN, ".")[0]
		if podName == fmt.Sprintf("%s-%d", stsName, computeNode.index) {
			pods = append(pods, computeNode)
		}
	}
	return pods
}

// DropWarehouse drops a warehouse from the FE, for a StarRocksWarehouse that was deleted.
//
// An FE can refuse to drop a warehouse that still has compute nodes: the warehouse extension of the Deep.BI
// builds of StarRocks does, where the enterprise FE drops the nodes along with the warehouse. The nodes that
// are pods of stsName, the StatefulSet of the warehouse, are deleted with it, so when the FE refuses they are
// dropped from the FE first and the warehouse is dropped again. A node that anything else registered in the
// warehouse is left alone; the FE then keeps the warehouse, and the error says so.
func (executor *SQLExecutor) DropWarehouse(ctx context.Context, db *sql.DB, warehouseName, stsName string) error {
	logger := logr.FromContextOrDiscard(ctx)
	if db == nil {
		var err error
		if db, err = sql.Open("mysql", executor.dsn()); err != nil {
			return err
		}
		defer db.Close()
	}

	refused := executor.ExecuteDropWarehouse(ctx, db, warehouseName)
	if refused == nil {
		return nil
	}
	result, err := executor.QueryShowComputeNodes(ctx, db)
	if err != nil {
		return errors.Join(refused, err)
	}
	nodes := podsOfStatefulSet(result.ComputeNodesByWarehouse[object.GetWarehouseNameInFE(warehouseName)], stsName)
	if len(nodes) == 0 {
		return refused
	}
	logger.Info("the FE did not drop the warehouse, drop its compute nodes first and try again",
		"warehouse", warehouseName, "computeNodes", len(nodes), "error", refused.Error())
	for _, node := range nodes {
		if err = executor.ExecuteDropComputeNode(ctx, db, node); err != nil {
			return fmt.Errorf("drop compute node %s of warehouse %s: %w", node.FQDN, warehouseName, err)
		}
		logger.Info("drop compute node success", "computeNode", node)
	}
	return executor.ExecuteDropWarehouse(ctx, db, warehouseName)
}

// ExecuteDropWarehouse executes the SQL statement to drop a warehouse.
func (executor *SQLExecutor) ExecuteDropWarehouse(ctx context.Context, db *sql.DB, warehouseName string) error {
	warehouseNameInFE := object.GetWarehouseNameInFE(warehouseName)
	return executor.ExecuteContext(ctx, db, fmt.Sprintf("DROP WAREHOUSE %s", warehouseNameInFE))
}
