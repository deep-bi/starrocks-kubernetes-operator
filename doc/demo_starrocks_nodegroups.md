# Demo: StarRocks node groups on kind

A walk-through for a demo on a laptop: a kind cluster, the operator built from this branch, one StarRocks cluster,
one CN node group and one FE observer node group.

You need `docker`, `kind`, `kubectl`, and about 8 GB of free memory. Run every command from the root of this
repository.

## 1. Create the kind cluster

```bash
kind create cluster --name sr-nodegroups-demo
kubectl cluster-info --context kind-sr-nodegroups-demo
```

kind ships a default StorageClass (`standard`), which the volumes of this demo use.

## 2. Install the operator

The node group controller is not in a released image yet, so build the operator from this branch.

```bash
export IMG=techdeepbi/starrocks:operator-nodegroups-demo
docker build -t $IMG .
kind load docker-image $IMG --name sr-nodegroups-demo
```

If `kind load` fails with `content digest ... not found`, import the image this way instead:

```bash
docker save --platform linux/amd64 $IMG | docker exec -i sr-nodegroups-demo-control-plane \
  ctr --namespace=k8s.io images import --digests --snapshotter=overlayfs -
```

Install the CRDs first. The node group controller only starts when it finds its CRD.

```bash
kubectl apply --server-side \
  -f deploy/starrocks.com_starrocksclusters.yaml \
  -f deploy/starrocks.com_starrockswarehouses.yaml \
  -f deploy/starrocks.com_starrocksnodegroups.yaml
```

Install the operator and point it at the image you built.

```bash
kubectl apply -f deploy/operator.yaml
kubectl -n starrocks patch deployment kube-starrocks-operator --type=json -p '[
  {"op":"replace","path":"/spec/template/spec/containers/0/image","value":"'$IMG'"},
  {"op":"replace","path":"/spec/template/spec/containers/0/imagePullPolicy","value":"IfNotPresent"}]'
kubectl -n starrocks rollout status deployment kube-starrocks-operator
```

Check that the node group controller started:

```bash
kubectl -n starrocks logs deployment/kube-starrocks-operator | grep -i nodegroup | head -5
```

### Or: run the operator on your machine

Instead of the Deployment, with Go 1.25 installed and after the CRDs are applied:

```bash
go run cmd/main.go
```

It uses your current kubeconfig context and watches all namespaces. Leave it running in its own terminal.

## 3. Install a StarRocks cluster

One FE and one CN, with the FE metadata on a persistent volume. There is no BE: node groups only run CN and FE
observers, and the demo creates no tables.

```bash
kubectl create namespace demo
cat <<'EOF' | kubectl apply -f -
apiVersion: starrocks.com/v1
kind: StarRocksCluster
metadata:
  name: sr
  namespace: demo
spec:
  starRocksFeSpec:
    image: starrocks/fe-ubuntu:4.1-latest
    replicas: 1
    requests: {cpu: 200m, memory: 1Gi}
    limits: {cpu: "2", memory: 4Gi}
    storageVolumes:
      - name: fe-meta
        storageSize: 5Gi
        mountPath: /opt/starrocks/fe/meta
  starRocksCnSpec:
    image: starrocks/cn-ubuntu:4.1-latest
    replicas: 1
    requests: {cpu: 100m, memory: 512Mi}
    limits: {cpu: "1", memory: 2Gi}
EOF
```

Wait until the cluster is running. The first start pulls the StarRocks images and takes a few minutes.

```bash
kubectl -n demo get starrockscluster sr -w     # Ctrl-C when PHASE is running
kubectl -n demo get pods
```

Expected pods: `sr-fe-0`, `sr-cn-0`.

## 4. Install the node groups

A CN group of two pods and an observer group of one pod. Neither sets an image: they run the images of the cluster.

```bash
cat <<'EOF' | kubectl apply -f -
apiVersion: starrocks.com/v1
kind: StarRocksNodeGroup
metadata:
  name: spot
  namespace: demo
spec:
  starRocksCluster: sr
  role: cn
  template:
    replicas: 2
    requests: {cpu: 100m, memory: 512Mi}
    limits: {cpu: "1", memory: 2Gi}
---
apiVersion: starrocks.com/v1
kind: StarRocksNodeGroup
metadata:
  name: readers
  namespace: demo
spec:
  starRocksCluster: sr
  role: fe-observer
  template:
    replicas: 1
    requests: {cpu: 200m, memory: 1Gi}
    limits: {cpu: "2", memory: 4Gi}
    storageVolumes:            # required for observers
      - name: fe-meta
        storageSize: 5Gi
        mountPath: /opt/starrocks/fe/meta
EOF
```

## 5. Check the status

```bash
kubectl -n demo get nodegroups
```

After a minute or two:

```
NAME      CLUSTER   ROLE          DESIRED   READY   REGISTERED   PHASE     UPGRADE
readers   sr        fe-observer   1         1       1            running   UpToDate
spot      sr        cn            2         2       2            running   UpToDate
```

`READY` is what Kubernetes sees, `REGISTERED` is what the FE sees. `UPGRADE` tells whether the group runs the image
of its cluster; `-o wide` adds its upgrade wave, the image it runs and the image the cluster asks for.

```bash
kubectl -n demo get pods
kubectl -n demo get statefulsets
kubectl -n demo get nodegroups spot -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}{"\n"}{end}'
kubectl -n demo get nodegroups spot -o jsonpath='{.status.image}{"\n"}'
```

Expected new pods: `spot-cn-0`, `spot-cn-1`, `readers-fe-0`. The image of `spot` is the CN image of the cluster.

## 6. Check the Services

```bash
kubectl -n demo get services
```

Each group has its own two Services next to the ones of the cluster:

- `spot-cn-service`, `spot-cn-search`
- `readers-fe-service`, `readers-fe-search`

The FE Service of the cluster reaches only the FE of the cluster, the Service of the group only the observer:

```bash
kubectl -n demo get endpointslices -l kubernetes.io/service-name=sr-fe-service \
  -o jsonpath='{range .items[*].endpoints[*]}{.targetRef.name}{"\n"}{end}'
kubectl -n demo get endpointslices -l kubernetes.io/service-name=readers-fe-service \
  -o jsonpath='{range .items[*].endpoints[*]}{.targetRef.name}{"\n"}{end}'
```

## 7. Ask StarRocks

```bash
alias srsql='kubectl -n demo exec sr-fe-0 -- mysql -h127.0.0.1 -P9030 -uroot'

srsql -e 'SHOW FRONTENDS\G' | grep -E 'IP|Role|Alive'
srsql -e 'SHOW COMPUTE NODES\G' | grep -E 'IP|Alive'
```

`SHOW FRONTENDS` lists `sr-fe-0` as `LEADER` and `readers-fe-0` as `OBSERVER`. `SHOW COMPUTE NODES` lists `sr-cn-0`,
`spot-cn-0` and `spot-cn-1`, all alive.

Run a query through the observer:

```bash
kubectl -n demo exec sr-fe-0 -- mysql -hreaders-fe-service -P9030 -uroot -e 'SHOW DATABASES'
```

## 8. Scale a group

```bash
kubectl -n demo scale nodegroups spot --replicas=3
kubectl -n demo get nodegroups -w              # Ctrl-C when spot shows 3 / 3 / 3
srsql -e 'SHOW COMPUTE NODES\G' | grep -E 'IP|Alive'
```

Scale in. The operator drops the removed node from the FE:

```bash
kubectl -n demo scale nodegroups spot --replicas=1
kubectl -n demo get nodegroups -w              # Ctrl-C when spot shows 1 / 1 / 1
srsql -e 'SHOW COMPUTE NODES\G' | grep -E 'IP|Alive'
```

`spot-cn-1` and `spot-cn-2` are gone from the list; `sr-cn-0` and `spot-cn-0` remain.

## 9. One FE Service for the cluster and its observers (optional)

The FE pods of a cluster created by this operator already carry the label the observers carry,
`app.starrocks.io/fe-service: <cluster>`, so nothing restarts:

```bash
kubectl -n demo get pods -L app.starrocks.io/fe-service
kubectl -n demo annotate starrockscluster sr starrocks.com/fe-service-includes-observers=true
kubectl -n demo get svc sr-fe-service -o jsonpath='{.spec.selector}{"\n"}'
kubectl -n demo get endpointslices -l kubernetes.io/service-name=sr-fe-service \
  -o jsonpath='{range .items[*].endpoints[*]}{.targetRef.name}{"\n"}{end}'
```

`sr-fe-service` now reaches both `sr-fe-0` and `readers-fe-0`. Remove the annotation to move it back:

```bash
kubectl -n demo annotate starrockscluster sr starrocks.com/fe-service-includes-observers-
```

A cluster that was created by an earlier version of the operator has FE pods without the label. There the annotation
adds the label, which restarts the FE once, and it is ignored (warning event `FeServiceNotShared`) when the FE
metadata is not on a persistent volume.

## 10. Upgrade

A node group has no image tag of its own. You upgrade by changing the image of the StarRocksCluster, and nothing
else: the cluster upgrades first, its node groups after it.

The demo needs a second image tag. Give the images you already run another name and load it into kind:

```bash
for c in fe cn; do
  docker pull starrocks/$c-ubuntu:4.1-latest
  docker tag starrocks/$c-ubuntu:4.1-latest starrocks/$c-ubuntu:4.1-demo
  kind load docker-image starrocks/$c-ubuntu:4.1-demo --name sr-nodegroups-demo
done
```

Watch the groups in a second terminal:

```bash
kubectl -n demo get nodegroups -o wide -w
```

Change the image of the cluster:

```bash
kubectl -n demo patch starrockscluster sr --type=merge -p '{"spec":{
  "starRocksFeSpec":{"image":"starrocks/fe-ubuntu:4.1-demo"},
  "starRocksCnSpec":{"image":"starrocks/cn-ubuntu:4.1-demo"}}}'
```

What you see, in this order:

1. `UPGRADE` of both groups turns to `WaitingForCluster`. `IMAGE` is still the old image, `TARGET` the new one. The
   groups keep serving, and `kubectl scale` still works on them.
2. The cluster rolls: `sr-fe-0` first, then `sr-cn-0`.
3. When every pod of the cluster runs the new image and is ready, `UPGRADE` turns to `Upgrading` and `IMAGE` to the new
   image. Each group replaces its pods one at a time.
4. `UPGRADE` turns to `UpToDate`.

The reason a group waits, and each step, are also in its conditions and events:

```bash
kubectl -n demo get nodegroups spot \
  -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
kubectl -n demo get events --field-selector involvedObject.kind=StarRocksNodeGroup --sort-by=.lastTimestamp
```

The events are `UpgradeWaiting`, `UpgradeStarted` and `UpgradeCompleted`. If the new image does not start on the
cluster, the groups stay on `WaitingForCluster` and on the old image; set the image of the cluster back and they return
to `UpToDate` without a restart.

### Upgrade the groups one after another

After the cluster, all groups upgrade together. To give them an order, set `spec.upgradeWave`: the lowest wave goes
first, and a group starts only when every group of a lower wave runs the new image and is ready. Groups with the same
number upgrade together. The default is `0`.

Make `readers` wait for `spot`:

```bash
kubectl -n demo patch nodegroups readers --type=merge -p '{"spec":{"upgradeWave":1}}'
kubectl -n demo get nodegroups -o wide
```

`WAVE` shows `1` for `readers`. Changing the wave restarts nothing. Now change the image of the cluster again, here
back to the first tag:

```bash
kubectl -n demo patch starrockscluster sr --type=merge -p '{"spec":{
  "starRocksFeSpec":{"image":"starrocks/fe-ubuntu:4.1-latest"},
  "starRocksCnSpec":{"image":"starrocks/cn-ubuntu:4.1-latest"}}}'
```

What you see, in this order:

1. Both groups show `WaitingForCluster` while the cluster rolls.
2. `spot` turns to `Upgrading`. `readers` turns to `WaitingForGroups` and stays on the old image.
3. `spot` turns to `UpToDate`. Only then `readers` turns to `Upgrading`, and to `UpToDate` after it.

While `readers` waits, its condition names the group it waits for:

```bash
kubectl -n demo get nodegroups readers -o jsonpath='{.status.conditions[?(@.type=="UpToDate")].message}{"\n"}'
```

```
the group stays on image starrocks/fe-ubuntu:4.1-demo: node group spot of upgrade wave 0 is rolling out image starrocks/cn-ubuntu:4.1-latest: 1 of 2 pods run it
```

The wave orders upgrades only. Scaling a group, or any other change of its spec, is applied right away. A group of
a lower wave that never becomes ready keeps the later waves on `WaitingForGroups`.

## 11. What is refused

An observer group without a persistent volume is not deployed:

```bash
cat <<'EOF' | kubectl apply -f -
apiVersion: starrocks.com/v1
kind: StarRocksNodeGroup
metadata:
  name: novolume
  namespace: demo
spec:
  starRocksCluster: sr
  role: fe-observer
  template:
    replicas: 1
EOF
kubectl -n demo get nodegroups novolume
kubectl -n demo get nodegroups novolume -o jsonpath='{.status.conditions[0].message}{"\n"}'
kubectl -n demo delete nodegroups novolume
```

The role of a group cannot be changed:

```bash
kubectl -n demo patch nodegroups spot --type=merge -p '{"spec":{"role":"fe-observer"}}'
```

## 12. Delete a group

```bash
kubectl -n demo delete nodegroups readers
srsql -e 'SHOW FRONTENDS\G' | grep -E 'IP|Role|Alive'
kubectl -n demo get pods,services
```

The observer is gone from `SHOW FRONTENDS`, and so are its pod and its Services. Its volume claim stays, as for any
StatefulSet:

```bash
kubectl -n demo get pvc
```

## 13. Clean up

```bash
kind delete cluster --name sr-nodegroups-demo
```
