# Phase 0 — K3s `local-nvme` Validation Runbook

Run these steps on a bare-metal K3s cluster to validate `rancher.io/local-path` NVMe binding, non-root UID ownership, and read-only worker Pod scheduling before Phase 1.

## 1. Configure `local-nvme` StorageClass
Verify `/mnt/nvme/cosmos` is mounted on NVMe on your target nodes (`findmnt /mnt/nvme/cosmos`) and added to `kube-system/local-path-config`, then apply:

```bash
kubectl apply -f hack/phase0/k3s/00-storageclass-local-nvme.yaml
```

## 2. Deploy Single-Node `gaiad` Pod & Verify NVMe Binding
```bash
kubectl apply -f hack/phase0/k3s/01-validation-pod.yaml
kubectl wait --for=condition=Ready pod/phase0-gaiad --timeout=120s

# Confirm PVC bound on the expected host under /mnt/nvme/cosmos
NODE=$(kubectl get pod phase0-gaiad -o jsonpath='{.spec.nodeName}')
PV=$(kubectl get pvc phase0-nvme-pvc -o jsonpath='{.spec.volumeName}')
echo "Node=$NODE PV=$PV"
kubectl get pv "$PV" -o jsonpath='{.spec.hostPath.path}{"\n"}'

# Observe live committed height via CometBFT /abci_info
kubectl exec phase0-gaiad -- sh -c 'wget -qO- http://127.0.0.1:26657/abci_info'
```

## 3. Gracefully Stop `phase0-gaiad` & Validate Read-Only Worker Job
```bash
# Confirm Node is Ready, then gracefully delete the Pod (never --force)
kubectl get node "$NODE"
kubectl delete pod phase0-gaiad
kubectl wait --for=delete pod/phase0-gaiad --timeout=90s

# Build & import phase0-probe image into K3s (or push to your registry):
#   CGO_ENABLED=0 go build -o /tmp/phase0-probe ./cmd/phase0-probe
# Run the read-only probe Job
kubectl apply -f hack/phase0/k3s/02-ro-snapshot-worker-job.yaml
kubectl wait --for=condition=complete job/phase0-ro-db-probe --timeout=60s

# Confirm Job landed on the SAME host as phase0-gaiad and extracted exact height
JOB_POD=$(kubectl get pods -l job-name=phase0-ro-db-probe -o jsonpath='{.items[0].metadata.name}')
echo "JobNode=$(kubectl get pod "$JOB_POD" -o jsonpath='{.spec.nodeName}') (expected $NODE)"
kubectl logs "$JOB_POD"
```

## 4. Clean Up Job & Confirm Pod Resumes on Same PVC
```bash
kubectl delete job phase0-ro-db-probe --propagation-policy=Background
kubectl apply -f hack/phase0/k3s/01-validation-pod.yaml
kubectl wait --for=condition=Ready pod/phase0-gaiad --timeout=120s
```
