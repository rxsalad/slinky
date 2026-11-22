<a id="top"></a>

# Deploying the Slinky Cluster (medium: B300×8 / MI325X×8)

> A hands-on record of deploying Slinky (Slurm on Kubernetes, Mode A) on DigitalOcean Kubernetes (DOKS), medium spec: 8-GPU fabric nodes. Sections follow the order of implementation: cluster → shared storage (DO Spaces + rclone) → accounting database (MariaDB) → Slinky operator → image builds → CPU cluster (rx-slurm1) → CPU application tests → GPU cluster (rx-slurm2) → GPU application tests. For the full picture after everything was implemented, see the [Deployment Overview](#overview) at the top.
>
> This document records only hands-on work (steps, commands, measured results). Concepts and principles are in `concepts.md` (Chinese); integration approaches and design choices are in `slurm-k8s.md` (Chinese). YAML files live in the `medium/` subdirectory. All commands are run on nuc, from the directory containing this document; **nuc is assumed to be fully configured** (`doctl`, `kubectl`, `Helm`, `rclone`, and Spaces credentials all in place) — installation and configuration of these tools are not covered. Items marked "inferred", "not tested", or "unverified" have not been verified on this cluster.

**Key differences from the basic cluster (`basic.md`, nyc2, H100×1 + MI325X×1):**

| | basic (nyc2) | medium (sfo2, this document) |
|---|---------------|------------------------|
| GPU nodes | 1× single-GPU H100, 1× single-GPU MI325X | 1× **B300×8**, 1× **MI325X×8**, **fabric** instance types (with RDMA NICs, see 1.7) |
| Shared storage | NFS (in the nyc2 VPC, static PV/PVC) | **DO Spaces + rclone** (no NFS in sfo2, see Chapter 2) |
| Node access | VPC private network | Public-IP SSH (see 1.6) |
| Multi-GPU communication | Impossible (single GPU) | Hardware foundation in place (`rdma/fabric*` devices + 1.8 NIC passthrough); NCCL/RCCL pending verification |

## Table of Contents

- **[Deployment Overview](#overview)**
- **[1. Creating the K8S Cluster](#c1)**
  - [1.1 Cluster plan](#c1-1)
  - [1.2 Prerequisites](#c1-2)
  - [1.3 Creating the cluster](#c1-3)
  - [1.4 Node pool addition: rs-power-cpu-pool](#c1-4)
  - [1.5 Verifying the cluster](#c1-5)
  - [1.6 Node SSH access](#c1-6)
  - [1.7 GPU and RDMA inventory](#c1-7)
  - [1.8 RDMA NIC passthrough (Multus + NAD)](#c1-8)
  - [1.9 Storage classes](#c1-9)
  - [1.10 Cleanup](#c1-10)
- **[2. Shared Storage (DO Spaces + rclone, replacing NFS)](#c2)**
  - [2.1 Design](#c2-1)
  - [2.2 Deployment](#c2-2)
  - [2.3 Verification](#c2-3)
  - [2.4 Boundaries and caveats](#c2-4)
  - [2.5 Cleanup (when needed)](#c2-5)
  - [2.6 Cluster component inventory: DOKS built-ins vs. add-ons](#c2-6)
- **[3. Deploying MariaDB (the Slurm accounting database)](#c3)**
  - [3.1 Deployment and verification](#c3-1)
  - [3.2 Multiple clusters sharing one MariaDB](#c3-2)
  - [3.3 Lifecycle of accounting data (viewing and cleanup)](#c3-3)
  - [3.4 Components installed in this chapter](#c3-4)
- **[4. Deploying Slinky (the operator layer)](#c4)**
  - [4.1 Deployment steps](#c4-1)
  - [4.2 Verification and component inventory](#c4-2)
- **[5. Building Images (slurmd and login variants)](#c5)**
  - [5.1 Dockerfiles](#c5-1)
  - [5.2 Building and pushing](#c5-2)
  - [5.3 Verification](#c5-3)
  - [5.4 Using them in the cluster (general principles)](#c5-4)
  - [5.5 Current versions](#c5-5)
- **[6. Deploying the CPU Slurm Cluster (rx-slurm1)](#c6)**
  - [6.1 Design](#c6-1)
  - [6.2 Prerequisites (one-time)](#c6-2)
  - [6.3 Deployment steps](#c6-3)
  - [6.4 Verification results](#c6-4)
  - [6.5 Network troubleshooting inside login](#c6-5)
  - [6.6 A worker's two names](#c6-6)
  - [6.7 Who manages workers: NodeSet holds pods directly](#c6-7)
  - [6.8 Cleanup (when needed)](#c6-8)
- **[7. rx-slurm1 Application Tests: Cross-Node AllReduce](#c7)**
  - [7.1 The three experiments and overall conclusions](#c7-1)
  - [7.2 PyTorch allReduce (torchrun vs. plain srun)](#c7-2)
  - [7.3 MPI allReduce (mpi4py)](#c7-3)
  - [7.4 Pitfalls hit during the experiments (measured record)](#c7-4)
- **[8. Deploying the GPU Slurm Cluster (rx-slurm2)](#c8)**
  - [8.1 Design](#c8-1)
  - [8.2 Prerequisites (one-time)](#c8-2)
  - [8.3 Deployment steps](#c8-3)
  - [8.4 Verification checklist](#c8-4)
  - [8.5 Cleanup (when needed)](#c8-5)
- **[9. rx-slurm2 Application Tests: GPU AllReduce](#c9)**
  - [9.1 Test plan and results](#c9-1)
  - [9.2 Test code and submission scripts](#c9-2)
  - [9.3 Pitfalls hit during the experiments (measured record)](#c9-3)
- **[Appendix: Measured Command Outputs](#appendix)**
---

<a id="overview"></a>

## Deployment Overview

All implementation was completed on 2026-11-21/22. Four layers of infrastructure (cluster, storage, accounting, operator) + two Slurm clusters (CPU/GPU) + two rounds of application tests, each in its own chapter; the cross-node RDMA experiment is the only remaining next step. This section is the one-page overview of the whole cluster — when rebuilding the cluster from scratch, reinstall row by row and go back to each chapter for the exact commands.

**Layer summary:**

| Layer | Contents | Location (ns) | Chapter | Status |
|----|------|-----------|------|------|
| K8S cluster | DOKS `rs-sfo2-hybrid-solutions`: 2 management CPU + 2 power CPU (taint-reserved) + B300×8 + MI325X×8, 6 nodes total; Multus + ip-preserving-host-device CNI + NAD×24, ssh-pubkey-installer, rclone-ds installed | `kube-system` etc. | 1, 2 | ✅ |
| Shared storage | DO Spaces `rs-hpc` → rclone mount → `/mnt/ds` on every node → Slurm `/shared` | `kube-system` | 2 | ✅ |
| Accounting database | mariadb-operator + single instance `mariadb-0` (11.8), shared by both Slurm clusters | `mariadb` | 3 | ✅ |
| Slinky operator | cert-manager + slurm-operator 1.2.4 (webhook certificate chain) | `cert-manager`, `slinky` | 4 | ✅ |
| Images | Docker Hub `richardxgf/slurm`: `:cpu-v2`, `:login-cpu-v1`, `:b300-v1`, `:mi325x-v1` | — | 5 | ✅ |
| CPU cluster `rx-slurm1` | 2 workers (power pool, 4-core/12GiB limits), torch-cpu stack | `rx-slurm1` | 6 | ✅ |
| GPU cluster `rx-slurm2` | b300-0 + mi325-0 (GPU 8 + RDMA dual-layer passthrough, no CPU/MEM limits), CUDA/ROCm stack | `rx-slurm2` | 8 | ✅ |

**Entry points (change on every deployment — use the query commands, don't hardcode):**

| Entry point | Current value (2026-11-22) | Query |
|------|---------------------|------|
| rx-slurm1 login SSH (LB) | `138.197.237.54` | `kubectl -n rx-slurm1 get svc` |
| rx-slurm2 login SSH (LB) | `167.172.10.224` | `kubectl -n rx-slurm2 get svc` |
| Node SSH (public IPs, change on rebuild) | see the table in 1.6 | `doctl compute droplet list` |
| Accounting DB | `mariadb.mariadb.svc:3306` (FQDN, stable) | — |

**Bandwidth conclusions from the two test rounds (same operation: allReduce):**

| Environment | Path | busbw | Chapter |
|------|------|-------|------|
| rx-slurm1 CPU cross-node (4-core/pod limit) | Cilium overlay TCP | 0.20 GiB/s | 7 |
| rx-slurm2 CPU cross-node b300↔mi325 (unlimited cores) | same overlay | 0.64 GiB/s | 9 |
| B300 8-GPU single node | NVLink domain | 780 GiB/s | 9 |
| MI325X 8-GPU single node | Infinity Fabric domain | 297 GiB/s | 9 |

**Outstanding / deferred:**

- **Cross-node RDMA (next step)**: NCCL/RCCL over the fabric NICs (b300-0 ↔ mi325-0; the RDMA dual layer is in place: 1.7 resources + 1.8 passthrough + 8.4 verification). Once done, update the table above and write Chapter 10.
- **B300 node `fabric15` NIC failure** (1.7): 15 of 16 usable; either open a support ticket to replace the node, or avoid that rail for the experiments.

**Measured command output archive:** all raw outputs (node/pod inventories, both Slurm views with job history, device inventories, Helm release ledger) are in the [Appendix](#appendix) — useful for troubleshooting and for diffing after a cluster rebuild.

---

<a id="c1"></a>

## 1. Creating the K8S Cluster

**Goal:** use DOKS to create the foundation for Slinky: CPU node pools to host the management components, and two **fabric** GPU node pools — NVIDIA B300×8 and AMD MI325X×8 — as Slurm compute nodes. The cluster was created and verified on 2026-11-21. This chapter runs in four parts, in operational order: **creation and verification** (1.1-1.5) → **node access** (1.6) → **resources and extensions** (1.7-1.8) → **wrap-up** (1.9 storage classes, 1.10 cleanup).

<a id="c1-1"></a>

### 1.1 Cluster Plan

| Item | Value |
|------|------|
| Cluster name / ID | `rs-sfo2-hybrid-solutions` / `2af0f7c8-6e33-420d-b5e3-c678bf0e485e` |
| Region / VPC | `sfo2` / `default-sfo2` (`10.120.0.0/20`) |
| K8S version | `1.36.6-do.0` |
| CPU node pool | `rs-cpu-pool`: 2 × `s-4vcpu-16gb-320gb-intel` (management plane, present at creation) |
| CPU node pool (added) | `rs-power-cpu-pool`: 2 × `s-8vcpu-16gb-intel`, **reserved for Slurm CPU workers**, tainted (see 1.4) |
| NVIDIA node pool | `rs-b300x8-pool`: 1 × `gpu-b300x8-2304gb-fabric-contracted` (8 × B300, 2304GB, fabric) |
| AMD node pool | `rs-mi325x8-pool`: 1 × `gpu-mi325x8-2048gb-fabric-contracted` (8 × MI325X, 2048GB, fabric) |
| Pod / Service subnets | `10.121.0.0/16` / `10.120.32.0/19` |
| Tags | `rs-test` |
| Created | 2026-11-21 16:44 UTC |

Difference from the basic cluster (`basic.md` 1.1): the GPU nodes are **8-GPU fabric instance types** (with RDMA NICs, see 1.7), not single-GPU types.

<a id="c1-2"></a>

### 1.2 Prerequisites

- nuc fully configured: `doctl` (authenticated via `doctl auth init`), `kubectl`, Helm, rclone (see the top of this document).
- The account has GPU Droplet quota in `sfo2` (`gpu-b300x8-2304gb-fabric-contracted`, `gpu-mi325x8-2048gb-fabric-contracted`; fabric types may require contracted quota — unverified).

<a id="c1-3"></a>

### 1.3 Creating the Cluster

The cluster was created by the user; the original command was not recorded. Below is an **equivalent command reconstructed from the actual parameters**:

``` bash
doctl kubernetes cluster create rs-sfo2-hybrid-solutions \
  --region sfo2 \
  --version 1.36.6-do.0 \
  --node-pool "name=rs-cpu-pool;size=s-4vcpu-16gb-320gb-intel;count=2" \
  --node-pool "name=rs-b300x8-pool;size=gpu-b300x8-2304gb-fabric-contracted;count=1" \
  --node-pool "name=rs-mi325x8-pool;size=gpu-mi325x8-2048gb-fabric-contracted;count=1" \
  --tag "rs-test"

doctl kubernetes cluster kubeconfig save rs-sfo2-hybrid-solutions
```

**The kubeconfig must be downloaded manually after creation** (the second command): it merges the access configuration into `~/.kube/config` and switches the current context to `do-sfo2-rs-sfo2-hybrid-solutions`; without it, `kubectl` still points at some other cluster. This was done here — `kubectl config current-context` prints the right context.

<a id="c1-4"></a>

### 1.4 Node Pool Addition: rs-power-cpu-pool (reserved for Slurm CPU workers)

This is a separate operation from cluster creation (1.3), also performed on 2026-11-21.

``` bash
doctl kubernetes cluster node-pool create rs-sfo2-hybrid-solutions \
  --name rs-power-cpu-pool --size s-8vcpu-16gb-intel --count 2
# Reserve for Slurm CPU workers (keep regular workloads off): taint + label
doctl kubernetes cluster node-pool update rs-sfo2-hybrid-solutions rs-power-cpu-pool \
  --taint "workload=slurm-cpu-worker:NoSchedule" --label "workload=slurm-cpu-worker"
```

Measured: 2 nodes (`-3677pg`, `-3677pw`) Ready; taint and label in effect. **Semantics of the reservation:**

- Regular workloads (without a toleration) will not be scheduled there; the Slurm management components also stay on `rs-cpu-pool`.
- **DOKS default components are unaffected — by design**: the system DaemonSets (cilium, CSI, do-node-agent, telemetry) all carry `tolerations: operator: Exists`, so no taint affects them (measured: nodes Ready, all system pods Running; doctl natively providing `--taint` is exactly this use case). Our `rclone-ds` and `ssh-pubkey-installer` are also `operator: Exists` and automatically cover new nodes — which is exactly what CPU workers need (`/mnt/ds` and node components).
- **The CPU NodeSet (rx-slurm1's)**: design in 6.1 (2 replicas, power pool). The GPU cluster has no CPU NodeSet (rx-slurm2 has only GPU NodeSets). The `/shared` mount is identical for both kinds of NodeSet.

<a id="c1-5"></a>

### 1.5 Verifying the Cluster

``` bash
doctl kubernetes cluster list
kubectl config current-context        # do-sfo2-rs-sfo2-hybrid-solutions
kubectl get nodes -L doks.digitalocean.com/node-pool,node.kubernetes.io/instance-type
```

Current snapshot (2026-11-21, 4 nodes at creation + 2 added in 1.4; node OS: Debian 13 trixie, kernel 6.12.113, containerd 2.3.6, all on the `10.120.0.x` internal network):

```
NAME                      STATUS   ROLES   AGE    VERSION   NODE-POOL          INSTANCE-TYPE
rs-cpu-pool-36cduc        Ready    <none>  168m   v1.36.6   rs-cpu-pool        s-4vcpu-16gb-320gb-intel
rs-cpu-pool-36cduu        Ready    <none>  168m   v1.36.6   rs-cpu-pool        s-4vcpu-16gb-320gb-intel
rs-power-cpu-pool-3677pg  Ready    <none>  10m    v1.36.6   rs-power-cpu-pool  s-8vcpu-16gb-intel
rs-power-cpu-pool-3677pw  Ready    <none>  10m    v1.36.6   rs-power-cpu-pool  s-8vcpu-16gb-intel
rs-b300x8-pool-36cdu7     Ready    <none>  156m   v1.36.6   rs-b300x8-pool     gpu-b300x8-2304gb-fabric-contracted
rs-mi325x8-pool-36cdum    Ready    <none>  165m   v1.36.6   rs-mi325x8-pool    gpu-mi325x8-2048gb-fabric-contracted
```

**Schedulable resources per node type** (`allocatable` minus allocated is what is actually schedulable; utilization measured 2026-11-21 with Slurm uninstalled — system components only):

| Node | Allocatable CPU | Allocatable memory | GPUs | RDMA NICs | Current usage |
|------|-----------|-----------|-----|-----------|----------|
| `rs-cpu-pool-*` | 3.89 cores | ~13.3GiB | — | — | cpu ~13%, mem ~10% |
| power CPU (`3677pg/pw`) | 7.88 cores | ~13.3GiB | — (none) | — | cpu 612m (7%), mem 590Mi (4%), all system components |
| B300 (`36cdu7`) | 223.34 cores | ~3.36TiB | `nvidia.com/gpu: 8` | **15** (`fabric15` failed, 1.7) | cpu 822m (0%), mem 822Mi (0%) |
| MI325X (`36cdum`) | 159.5 cores | ~1.2TiB | `amd.com/gpu: 8` | 8 | cpu 822m (0%), mem 822Mi (0%) |

Key points: ① The GPU/RDMA columns are the **full amounts** in the uninstalled state — the Chapter 8 values' `nvidia.com/gpu: 8` and `rdma/fabric*` requests come out of these quotas; ② After Slurm is reinstalled, GPU node usage becomes the worker pods' requests (220 cores etc.), and each power node gains 4 cores/12GiB.

``` bash
kubectl describe node rs-b300x8-pool-36cdu7 | sed -n '/Allocated resources/,/Events:/p'   # usage
kubectl get nodes -o json | jq '.items[].status.allocatable'                              # allocatable
```

<a id="c1-6"></a>

### 1.6 Node SSH Access

Once the cluster is up, the first step is node access — the RDMA measurements in 1.7 and the GPU toolchain checks in Chapter 8 all require SSH into nodes. Apply `~/work/access/ssh-key-installer.yaml` (DaemonSet `ssh-pubkey-installer`, `kube-system`, tolerates all taints, idempotently writes the public key into every node's `/root/.ssh/authorized_keys`; applied and verified 2026-11-21):

``` bash
kubectl apply -f ~/work/access/ssh-key-installer.yaml
kubectl -n kube-system rollout status daemonset/ssh-pubkey-installer --timeout=180s
```

Every node has a **public IPv4** — SSH directly (`Host *` in `~/.ssh/config` already sets the private key and root user; the public key is exported at `~/.ssh/pk.pub`):

| Node | Public IP (2026-11-21) | Measured |
|------|---------|------|
| `rs-cpu-pool-36cduc` | `138.68.242.22` | SSH OK |
| `rs-cpu-pool-36cduu` | `159.65.70.158` | SSH OK |
| `rs-power-cpu-pool-3677pg` | `157.230.171.227` | SSH OK (added node; key installed automatically by the DaemonSet) |
| `rs-power-cpu-pool-3677pw` | `104.248.64.145` | SSH OK (same) |
| `rs-b300x8-pool-36cdu7` | `165.22.167.82` | SSH OK; `nvidia-smi -L` shows 8 × B300 SXM6 AC, driver 580.196.07 |
| `rs-mi325x8-pool-36cdum` | `157.245.236.3` | SSH OK; host has `/dev/kfd`, `/dev/dri/` (8 GPUs), `amdgpu` loaded; **no** rocm-smi (same as the basic cluster, see [concepts.md item 11](concepts.md#gpu-userland)) |

> ① Public IPs change when nodes are rebuilt/added — re-check with `doctl compute droplet list` or `kubectl get nodes -o wide`; the DaemonSet automatically covers new nodes (measured: zero-configuration on the power nodes). ② This public-key DaemonSet and the login nodes' SSH (the SSH overlay in 6.1, LB + CM) are **two different things**: the former gets you into the node (Droplet), the latter into the login pod.

<a id="c1-7"></a>

### 1.7 GPU and RDMA Inventory

**GPUs:** the later NodeSets need `nodeSelector` and `tolerations` per this table:

| Node pool | Labels | Taints |
|--------|------|------|
| rs-b300x8-pool | `doks.digitalocean.com/gpu-brand=nvidia`, `gpu-model=b300`, `image-variant=gpu-nvidia`, `nvidia.com/gpu=8` | `nvidia.com/gpu:NoSchedule` |
| rs-mi325x8-pool | `doks.digitalocean.com/gpu-brand=amd`, `gpu-model=mi325x`, `image-variant=gpu-amd`, `amd.com/gpu=8` | `amd.com/gpu:NoSchedule` |

``` bash
kubectl get nodes -o custom-columns='NAME:.metadata.name,NVIDIA:.status.allocatable.nvidia\.com/gpu,AMD:.status.allocatable.amd\.com/gpu'
```

Measured: B300 `NVIDIA=8`, MI325X `AMD=8` (matching the 1.5 quota table).

> On a freshly created node, `allocatable` contains no GPU resources; they appear only after the device plugin registers (about 12 minutes on the B300 node — slower than the basic cluster, but normal). Confirm before deploying pods with GPU requests.

**RDMA (fabric NICs, measured by SSH into the nodes):** the key difference between fabric instance types and the basic cluster, and the hardware foundation for NCCL/RCCL multi-GPU communication:

| | B300 node | MI325X node |
|---|-----------|-------------|
| RDMA devices | 20 `mlx5_*`: 16 Ethernet (RoCE) VFs (`mlx5_0-15`, 2 per GPU; one of them failed, see below) + 4 **ConnectX-7 InfiniBand** ports (`mlx5_16-19`, i.e. `ibp195s0f0-3`) | 8 `mlx5_*` (all Ethernet/RoCE VFs, 1 per GPU), **no** IB ports |
| `/dev/infiniband` | `uverbs0-19`, `umad0-19`, `issm16-19`, `rdma_cm` | `uverbs0-7`, `umad0-7`, `rdma_cm` (no issm — IB-specific) |
| Port status | **15 RoCE ACTIVE** (`fabric0-14`); the 16th **failed** (see below); 4 IB ports DOWN (no IB switch connected or not configured — unverified) | all 8 ACTIVE |
| NICs (lspci) | 16 × ConnectX mlx5Gen VF (Ethernet) + 1 × MT2910 **ConnectX-7** (4-port InfiniBand) | 8 × ConnectX mlx5Gen VF |
| K8S-exposed resources | `rdma/fabric0-15`, each allocatable 100 — **`fabric15` is 0 (the failed one)** | `rdma/fabric0-7`, each 100 |
| Plugin scheduling condition | `nodeSelector: doks.digitalocean.com/is-gpu-fabric-connected=true`, privileged container | same |

**⚠️ B300 node fabric NIC failure (confirmed 2026-11-21):** 1 of the 16 VFs is broken — on the host it retains its PCI name `enp142s0f1` (never renamed to `fabric15`) and status **DOWN** (not even LOWER_UP — the link is completely dead, not a configuration issue); the device plugin accordingly reports `rdma/fabric15` allocatable=0, and the VRF only has 15 entries. **15 usable.** Impact: the B300 rail-optimized topology is missing one rail (one GPU has only 1 usable VF left); the 1.8 NAD `roce-net-fabric15-rail-optimized` is effectively unusable. Options: open a DO ticket to replace the node (interrupts jobs — see basic.md 4.10 for the auto-remediation discussion), or avoid `fabric15` during the experiments (the NCCL `NCCL_IB_HCA` list must avoid it too).

Requesting `rdma/fabric*` resources on a Slinky NodeSet's slurmd pod hands the devices into the container (wiring per upstream `docs/usage/sriov.md`, unverified in this chapter); for NIC-level passthrough into pods, see 1.8.

<a id="c1-8"></a>

### 1.8 RDMA NIC Passthrough (Multus + NAD)

**Goal:** let a pod, besides its default eth0 (the pod network), **directly own the fabric RDMA NICs** (the netdev together with its IPv6 ULA address and routes) — only then can NCCL/RCCL over RoCE use the rail topology preconfigured on the node. This and the `rdma/fabric*` resources in 1.7 are **two different mechanisms**: the device plugin hands out `/dev/infiniband` device files (RDMA verbs direct access); this section moves the **NIC interfaces themselves** into pods (RoCE communication that needs IP).

Three components (files in `medium/`; **deployed 2026-11-21, installation-level verification passed, pod-level usage untested**):

| Component | Contents | Role |
|------|------|------|
| **Multus (thick flavor)** | DaemonSet `kube-multus-ds` (upstream manifest) | CNI meta-plugin: reads a pod's `k8s.v1.cni.cncf.io/networks` annotation and attaches the additional NICs defined by the NADs into the pod; also creates the CRD `network-attachment-definitions` |
| **ip-preserving-host-device CNI** | DaemonSet `ip-preserving-host-device-cni` (`medium/ip-preserving-host-device-cni.yaml`, image `ghcr.io/digitalocean-packages/ip-preserving-host-device:v1.0.0`, DO's package) | Installs the CNI binary on every node: when moving a host NIC into a pod it **preserves its IPv6 ULA address and routes**. **Used only for Rail-Optimized** (the B300 NADs reference it); Rail-Only (MI325X) uses `host-device` — a **standard CNI plugin that DOKS nodes ship with** (measured: it is among the 24 binaries in `/opt/cni/bin/`, no extra install), which moves the device but keeps no address |
| **NAD ×2 groups** | `medium/network-attachments.yaml` (8) + `medium/network-attachments-rail-optimized.yaml` (16) | The "menu" of additional NICs: pod annotations select them by name |

The two NAD groups correspond to the two GPU topologies (the NIC counts measured in 1.7):

| NAD group | Count | CNI type | Target node | Topology |
|--------|------|----------|----------|------|
| `roce-net-fabric0..7` | 8 | `host-device` (**standard plugin**, default) | MI325X (1 VF per GPU) | **Rail-Only**: 8 GPUs, 8 NICs |
| `roce-net-fabric0..15-rail-optimized` | 16 (**15 usable**, `fabric15` failed, see 1.7) | `ip-preserving-host-device` (**only this group**) | B300 (2 VFs per GPU) | **Rail-Optimized**: 16 NICs, ULA addresses/routes preserved |

``` bash
# 1. Multus (thick flavor)
kubectl apply -f https://raw.githubusercontent.com/k8snetworkplumbingwg/multus-cni/master/deployments/multus-daemonset-thick.yml

# 2. ip-preserving-host-device CNI (moves RDMA NICs into pods, preserving IPv6 ULA addresses and routes)
kubectl apply -f medium/ip-preserving-host-device-cni.yaml

# 3. NADs: MI325x8, Rail-Only (8, host-device)
kubectl apply -f medium/network-attachments.yaml

# 4. NADs: B300x8, Rail-Optimized (16, ip-preserving-host-device)
kubectl apply -f medium/network-attachments-rail-optimized.yaml
```

Installation verification (measured 2026-11-21):

| Check | Result |
|------|------|
| DaemonSet `kube-multus-ds` | 6/6 Ready (all nodes) |
| DaemonSet `ip-preserving-host-device-cni` | 6/6 Ready (all nodes; `system-node-critical`, hostNetwork, tolerates all taints) |
| CRD `network-attachment-definitions.k8s.cni.cncf.io` | created (by Multus) |
| NADs | **24**: `roce-net-fabric0..7` (8) + `roce-net-fabric0..15-rail-optimized` (16) |

``` bash
kubectl -n kube-system get ds kube-multus-ds ip-preserving-host-device-cni
kubectl get network-attachment-definitions.k8s.cni.cncf.io
```

> **NAD namespace and reference prefix:** both NAD groups are created in the **`default`** namespace. When a Multus annotation carries no prefix, the NAD is looked up only in the pod's own namespace (resolution rule in [concepts.md item 13](concepts.md#multus-ns)) — a pod not in `default` (e.g. rx-slurm2, in its own namespace) must write the full `default/roce-net-fabric0-rail-optimized`, otherwise `FailedCreatePodSandBox: cannot find a network-attachment-definition` (the pitfall hit during the rx-slurm2 deployment, see 8.4 ②).

**Pod-level usage (untested, for later):** a pod with the annotation `k8s.v1.cni.cncf.io/networks: roce-net-fabric0-rail-optimized` + landing on the matching GPU node should see the fabric NICs inside the container (with ULA addresses); on the Slurm side this will go into the values podSpec annotations later — it **stacks with** the `rdma/fabric*` resource requests of 8.1 (device files + NIC interfaces, both needed). The RoCE path for NCCL awaits the cross-node RDMA experiment.

<a id="c1-9"></a>

### 1.9 Storage Classes

| StorageClass | Reclaim policy | Default |
|--------------|----------|------|
| `do-block-storage` | Delete | yes (RWO) |
| `do-block-storage-retain` | Retain | no |
| `do-block-storage-xfs` / `-xfs-retain` | Delete / Retain | no |

**There is no RWX storage class** — so shared directories cannot go through PV/PVC; use DO Spaces + rclone (Chapter 2). The cluster was clean at creation: only the `default` and `kube-*` namespaces, no PV/PVC (checked).

<a id="c1-10"></a>

### 1.10 Cleanup

``` bash
doctl kubernetes cluster delete rs-sfo2-hybrid-solutions     # deletes the cluster and all nodes, unrecoverable
```

(To remove only the power pool: `doctl kubernetes cluster node-pool delete rs-sfo2-hybrid-solutions rs-power-cpu-pool`; to resize a pool: `node-pool update --count`, see the scaling experiments in basic.md 4.11.)

[↑ Back to TOC](#top)

---

<a id="c2"></a>

## 2. Shared Storage (DO Spaces + rclone, Replacing NFS)

**Goal:** give the login and compute nodes a shared directory (scripts, data, job output), mounted as `/shared` in Slurm. **sfo2 has no NFS service** (the basic cluster's NFS lives in the nyc2 VPC, unreachable across regions), so we use **DO Spaces** (S3-compatible object storage) + rclone: a DaemonSet runs `rclone mount` on every node to mount the bucket at the node's `/mnt/ds`, and Slurm pods pick it up via hostPath. The design follows section 2 of `~/work/slurm/advanced-roce.md` (the self-built variant: Slurm installed directly on Droplets, non-K8S, same bucket) — this chapter is its K8S-ification. **Deployed and verified on 2026-11-21 per the new design (`kube-system` namespace).** For the full cluster component inventory after storage was in place, see 2.6.

<a id="c2-1"></a>

### 2.1 Design

| Item | Value |
|------|------|
| Object storage | DO Spaces bucket `rs-hpc` (**sfo2**, same city as the nodes; now exclusively used by this cluster) |
| K8S side | DaemonSet `rclone-ds` (namespace **`kube-system`** — cluster infrastructure, peer of `ssh-pubkey-installer` and Multus, avoiding deletion together with a `slurm` namespace): a privileged pod running `rclone mount`; hostPath `/mnt/ds` with **Bidirectional mountPropagation** so the mount is visible to the host and to later pods; tolerates all taints to cover GPU nodes |
| Credentials | Spaces access/secret keys live in Secret `rclone-config` (`kube-system`, same namespace as the DaemonSet), generated from nuc's already-configured `~/.config/rclone/rclone.conf` |
| Mount options | `--vfs-cache-mode=writes --vfs-write-back=1s --dir-cache-time=5s --umask=000 --file-perms=0755 --dir-perms=0775 --allow-other --allow-non-empty` (advanced-roce.md's options + two medium-specific changes: `--allow-other` — by default fuse only allows the mounter to access the mount; **`--file-perms=0755` — keep the execute bit**: the original `--umask=022` strips the exec bit so binaries on /shared could not be run directly; fixed on 2026-11-22 after the Chapter 7 experiments caught it and verified: a script written across nodes as `-rwxr-xr-x` execs directly) |
| Data propagation | pod writes `/mnt/ds` → local VFS cache → uploaded to S3 1s after the file closes → other nodes' directory cache refreshes within 5s — **about 2-6s end to end** (measured: within 8s) |
| Slurm-side usage | each Slurm cluster's values mounts hostPath `/mnt/ds` at `/shared` on login/NodeSet, `mountPropagation: HostToContainer` (no PV/PVC needed) |

Difference from the basic cluster's NFS: this is not a POSIX filesystem and has no cross-machine file locking (boundaries in 2.4); the upside is that data lives in object storage, independent of cluster and region (the data survived the self-built rs-hpc cluster's deletion; the bucket is now exclusively used by this cluster).

<a id="c2-2"></a>

### 2.2 Deployment

Files in `medium/`: `rclone-ds.yaml` (DaemonSet), `rclone-test.yaml` (3 temporary verification pods, see 2.3).

Preliminaries: **nuc already has rclone configured** (remote `ds`; installation/configuration recorded in `~/work/配置-rclone.md`); **nothing to install on the nodes** — the DaemonSet uses the official image `rclone/rclone:1.71.2` with the binary inside; no `fuse3` install either (the node kernel has fuse built in and `/dev/fuse` is set up by udev — a privileged container can use it directly).

**Step 1: sanity-check nuc's configuration**

``` bash
rclone lsd ds:                     # should list rs-hpc (credentials work)
```

**Step 2: Secret** (in `kube-system`, same namespace as the DaemonSet; the `slurm` namespace is created by chapters 3/5 as needed)

``` bash
kubectl -n kube-system create secret generic rclone-config --from-file=rclone.conf=$HOME/.config/rclone/rclone.conf
```

**Step 3: DaemonSet**

``` bash
kubectl apply -f medium/rclone-ds.yaml
kubectl -n kube-system rollout status daemonset/rclone-ds --timeout=180s
```

Result: **6/6 Running** (1 pod per node: 2×`rs-cpu-pool`, 2×`rs-power-cpu-pool`, B300, MI325X; it was 4 nodes and 4/4 at deployment, and the DaemonSet automatically covered the new nodes when 1.4 added the power pool — zero config changes). Logs show `S3 bucket rs-hpc` mounted and ready. Key points:

- **`mountPropagation: Bidirectional` is mandatory on the DaemonSet side:** the fuse mount happens inside the rclone-ds pod's mount namespace; without bidirectional propagation `/mnt/ds` is just an empty directory to the host and other pods. Consumers (login/workers) only need `HostToContainer` — they mount nothing themselves. For the semantics of the three values see [concepts.md item 6](concepts.md#mount-propagation).
- **`--allow-other` is mandatory:** the Slurm pods that later access `/mnt/ds` are not the mounting process; fuse by default refuses other processes.
- **Resource limit 1Gi memory:** the VFS write cache buffers files locally before upload (`--vfs-cache-mode writes`) — watch it during large-write bursts.

<a id="c2-3"></a>

### 2.3 Verification

Start one temporary pod per node class (**`default` namespace** — test pods don't occupy application namespaces, and this doubles as a check that the hostPath is visible across namespaces; hostPath `/mnt/ds` + `HostToContainer` propagation), and have them write and read each other's files:

``` bash
kubectl apply -f medium/rclone-test.yaml
kubectl -n default wait --for=condition=Ready pod/ds-test-cpu pod/ds-test-nv pod/ds-test-amd --timeout=180s
kubectl -n default exec ds-test-cpu -- cat /mnt/ds/ds-test-cpu.txt /mnt/ds/ds-test-nv.txt /mnt/ds/ds-test-amd.txt
kubectl -n default exec ds-test-nv  -- cat /mnt/ds/ds-test-cpu.txt /mnt/ds/ds-test-amd.txt
kubectl -n default exec ds-test-amd -- cat /mnt/ds/ds-test-cpu.txt /mnt/ds/ds-test-nv.txt
# cleanup
kubectl -n default exec ds-test-cpu -- rm -f /mnt/ds/ds-test-*.txt
kubectl delete -f medium/rclone-test.yaml
```

Results (2026-11-21): all 3 pods Running (`default` namespace, landing on the CPU node, `rs-b300x8-pool-36cdu7`, `rs-mi325x8-pool-36cdum`); files written by the three nodes were **mutually visible with identical content**; the CPU pod saw all 3 files within 8s of writing. During cleanup we hit the "asynchronous deletion" pitfall (see 2.4); `rclone delete` confirmed the bucket ended up with only the original data.

Power-node supplementary verification (2026-11-21, after the pool was added): instead of new test pods, write inside the rclone-ds pod on a power node and read inside the rclone-ds pod on a CPU node — the content was readable across nodes 7s after writing, and the bucket was confirmed clean after deletion. So the power nodes' mounts and propagation work as well.

<a id="c2-4"></a>

### 2.4 Boundaries and Caveats

**This is not a POSIX filesystem** (same as advanced-roce.md 2.3; equally true under K8S):

- **No cross-machine file locks:** concurrent writes to the same file from multiple nodes overwrite each other; the convention is "one file, one writer". Slurm job outputs named `%x-%j` (jobname-jobid) never collide naturally, but avoid putting executables, conda environments, or anything needing atomic read/write on `/shared`.
- **Writes are asynchronous:** a "completed" write only means it entered the local VFS cache; upload starts 1s later, and readers may wait up to ~5s more for the directory cache. This window exists when jobs run on compute nodes and the login node elsewhere reads output; for urgent reads use `rclone cat/sync` via the remote to bypass it.
- **Deletes are asynchronous too (measured, 2026-11-21):** `rm`-ing test files through the mount and **immediately** deleting the pod (once the VFS's container dies, the deletion is lost) left the three files in the bucket; `rclone delete` had to clean them up. Lesson: **after deleting important data, wait a few seconds or confirm with `rclone ls`** before destroying the pod that mounts it; for test data, `rclone delete ds:rs-hpc/<file>` direct is the safest.
- **Every small read/write is an S3 request:** move bulk data with `rclone copy/sync` (from nuc, direct), not through the mount.
- **Mount-point single point of failure:** if the `rclone-ds` pod dies, that node's `/shared` is unavailable (the DaemonSet restarts it); a Spaces outage shows up the same way — hung or failing I/O.
- **Ownership:** with `--file-perms=0755 --umask=000`, written files are root:root **0755 (with exec bit)** — unlike the basic cluster's NFS `nobody`. Read-only access for the Slurm user (uid 401) is fine; multi-user writes need planning.
- **Data outlives the cluster:** delete or replace the cluster, the data stays (the bucket doesn't follow the cluster's life or death); confirmed-useless leftover directories can be cleaned.

<a id="c2-5"></a>

### 2.5 Cleanup (when needed)

``` bash
kubectl -n kube-system delete ds rclone-ds
kubectl -n kube-system delete secret rclone-config
kubectl -n default delete pod ds-test-cpu ds-test-nv ds-test-amd 2>/dev/null   # in case leftover test pods remain (in default)
```

- Data in the bucket is not deleted (to clean up use `rclone delete ds:rs-hpc/<dir>`).
- The `/mnt/ds` directory on the nodes is created by kubelet; after the DaemonSet is deleted it remains as an empty directory — harmless.

[↑ Back to TOC](#top)

---

<a id="c2-6"></a>

### 2.6 Cluster Component Inventory: DOKS Built-ins vs. Add-ons

(Placed at the end of this chapter because **the newest add-on is this chapter's `rclone-ds`** — after Chapter 1 installed the infrastructure and Chapter 2 the shared storage, it's the right moment for a full-cluster component inventory.)

**DOKS built-in components** (`kube-system`, inventory measured 2026-11-21, 6 nodes):

| Component | Count | Role |
|------|------|------|
| cilium, csi-do-node, doks-telemetry-config-reloader | 6 each (1 per node) | CNI; block-storage CSI; telemetry config |
| do-node-agent | 4 | node monitoring agent (not on GPU nodes) |
| hubble-relay, hubble-ui, coredns (2), konnectivity-agent (2) | | network observability, DNS, control-plane-to-node tunnel |
| k8s-nvidia-device-plugin, amd-gpu-device-plugin | 1 each | on the B300 and MI325X nodes respectively, exposing `nvidia.com/gpu: 8` / `amd.com/gpu: 8` |
| **rdma-shared-dp-ds** | **2** | **RDMA shared device plugin, 1 on each GPU node (shipped with fabric instance types; not present on the basic cluster)** |
| DCGM exporter, AMD metrics exporter | 1 each | on the B300 and MI325X nodes respectively, monitoring and telemetry |

**Add-on components** (installed in chapters 1-2 of this document; all `system-node-critical` or tolerating all taints, covering every node; after a cluster rebuild, reinstall per the corresponding sections):

| Component | Source | Section | Status |
|------|------|------|------|
| `ssh-pubkey-installer` (DaemonSet, 6 pods) | `~/work/access/ssh-key-installer.yaml` | 1.6 | resident |
| `kube-multus-ds` (thick flavor, 6 pods) + CRD `network-attachment-definitions` | upstream manifest | 1.8 | resident |
| `ip-preserving-host-device-cni` (DaemonSet, 6 pods) | `medium/ip-preserving-host-device-cni.yaml` | 1.8 | resident |
| NAD ×24 (`roce-net-fabric0..7` + `roce-net-fabric0..15-rail-optimized`) | `medium/network-attachments*.yaml` | 1.8 | resident (cluster-scoped objects) |
| `rclone-ds` (DaemonSet, 6 pods) + Secret `rclone-config` | `medium/rclone-ds.yaml` | Chapter 2 | **deployed** (`kube-system`) |

Pod-by-node comparison, power vs. B300 (measured 2026-11-21): a power node runs 6 pods (cilium, csi-do-node, do-node-agent, telemetry, ssh-pubkey-installer, rclone-ds — all DaemonSets; rclone-ds belongs to the kube-system namespace); a B300 node runs 8 (the 3 extra being the GPU/fabric components: DCGM exporter [3/3, replacing do-node-agent], the NVIDIA device plugin, and the RDMA plugin); the MI325X node differs only in having the AMD versions of the GPU components.

``` bash
# inventory commands
kubectl -n kube-system get ds
kubectl get network-attachment-definitions.k8s.cni.cncf.io
kubectl get pods -A --field-selector spec.nodeName=<node>     # per-node pod list
```

[↑ Back to TOC](#top)

---

<a id="c3"></a>

## 3. Deploying MariaDB (the Slurm Accounting Database)

**Goal:** provide the accounting backend for slurmdbd (`sacct`, fairshare, QoS). Design: mariadb-operator (26.10.2, `mariadb` namespace) + a single-instance `MariaDB` CR (pod `mariadb-0`, image 11.8) — **the database layer (operator + instance) lives entirely in the `mariadb` namespace, occupying no Slurm cluster's namespace**. Conceptual background (why not NFS, StorageClass, TLS) in [concepts.md items 4, 5, 7](concepts.md#db-storage). **Deployed and verified on 2026-11-21 per this chapter's design (`mariadb` ns).**

<a id="c3-1"></a>

### 3.1 Deployment and Verification

Configuration highlights: 10Gi data volume on `do-block-storage-retain` (Retain, so accidentally deleting the PVC doesn't lose data); `myCnf` shrinks buffers (256M/64M — management nodes have limited memory); database `slurm_acct_db`, user `slurm`, Secret name `mariadb-password` all match the slurm chart's `accounting.storageConfig` defaults, so no Slurm cluster needs changes. YAML: `medium/mariadb.yaml` (every field commented), `medium/mariadb-test.yaml` (verification client).

``` bash
# 1. operator (both releases' Helm ledgers go to the mariadb ns — the operator layer
#    stays in one place, so at uninstall time you don't have to remember "the other
#    one is in default". Mechanism in the "Helm release ledger" note below)
helm install mariadb-operator-crds mariadb-operator/mariadb-operator-crds --version 26.10.2 \
  --namespace mariadb --create-namespace
helm install mariadb-operator mariadb-operator/mariadb-operator --version 26.10.2 \
  --namespace mariadb
kubectl -n mariadb rollout status deploy --timeout=180s

# 2. the database instance
kubectl apply -f medium/mariadb.yaml
kubectl -n mariadb wait --for=condition=Ready pod/mariadb-0 --timeout=240s

# 3. verification (temporary client pod; delete when done)
kubectl apply -f medium/mariadb-test.yaml
kubectl -n mariadb logs mariadb-client-test          # view after the pod Completes
kubectl delete -f medium/mariadb-test.yaml

# 4. manual access (when needed)
kubectl -n mariadb exec -it mariadb-0 -c mariadb -- sh -c 'mariadb -u root -p"$MARIADB_ROOT_PASSWORD"'
```

**Helm release ledger:** the ledger is **Helm's private bookkeeping** — every install/upgrade writes the **full snapshot of all resources rendered at that time** into an ordinary Secret (`sh.helm.release.v1.<release>.v<N>`); it is a dimension **independent of the K8S resources' own namespace** (resource scope is decided by kind, ledger location by the `--namespace` at install time). Full mechanism in [concepts.md item 2](concepts.md#helm-releases). This section's **decision**: both releases' ledgers live in the `mariadb` ns — the operator layer stays in one place, so at uninstall time you don't have to remember "the other one is in default".

**Ledger snapshot:** each of the 6 releases in the cluster has its own ledger; rx-slurm2's revision history (REVISION 3 = the upgrade trail of the two fixes in 8.4) — raw output in the [Appendix](#appendix).

Verification results (measured 2026-11-21, `mariadb` ns):

| Check | Result |
|------|------|
| operator | 3 pods (operator, cert-controller, webhook) Running |
| `MariaDB` CR | `READY=True`, `PRIMARY=mariadb-0` |
| pod `mariadb-0` | Running, version `11.8.9-MariaDB-ubu2404` |
| Services | `mariadb` (ClusterIP 10.120.47.31:3306 — **the IP changes on every deploy, don't hardcode**), `mariadb-internal` (headless); the FQDN `mariadb.mariadb.svc` is what Slurm clusters put in values — **use the domain, not the IP** |
| PVC `storage-mariadb-0` | 10Gi Bound, `do-block-storage-retain` |
| Client verification | the `slurm` user logs in via the Service, sees `slurm_acct_db`, and can create/insert/query/drop tables |
| `myCnf` in effect | `innodb_buffer_pool_size=256M`, `innodb_log_file_size=64M`, `max_allowed_packet=256M` |

**Caveats:** TLS enabled but not enforced (slurmdbd connects without any TLS config; see [concepts.md item 7](concepts.md#mariadb-tls)); single instance, no backup, no HA; the PVC has no ownerReference (deleting the CR does not cascade-delete the volume).

**Cleanup (when needed):**

``` bash
kubectl delete -f medium/mariadb.yaml              # delete the CR first, then uninstall the operator
helm uninstall mariadb-operator -n mariadb
helm uninstall mariadb-operator-crds -n mariadb
kubectl delete ns mariadb
# Retain volumes survive PVC deletion: delete the PV + DO volume manually (doctl compute volume list, filter by the PVC ID)
```

<a id="c3-2"></a>

### 3.2 Multiple Clusters Sharing One MariaDB

slurmdbd's native design: multiple Slurm clusters can register into the same database, same schema.

**Storage layout (measured on MariaDB):**

| Layer | Contents |
|----|------|
| Cluster registry | shared `cluster_table`: one row per cluster (`name`, `control_host/port`, `rpc_version`, `deleted`) |
| Per-cluster tables | **table names carry a `<ClusterName>_` prefix**, ~22 tables per cluster (`rx-slurm1_job_table`, `..._assoc_table`, `..._usage_day_table`, etc.), **never mixed** |
| Global tables | a few shared ones: `user_table`, `qos_table`, `tres_table`, `acct_table`, etc. |

**The shape under Slinky (matching the "one namespace per Slurm cluster" convention):** each cluster has its own slurmdbd pod; the values' `accounting.storageConfig` all point at this one instance (host is the **FQDN** `mariadb.mariadb.svc`, resolvable across namespaces; `database`/`username` unchanged). **When creating `rs-slurm-2` etc. later, copy this block verbatim — only `clusterName` must be unique.** Two cross-namespace points:

1. The host must be the FQDN — short names only resolve within the same namespace (values already use the FQDN);
2. The Secret referenced by `passwordKeyRef` **can only come from the same namespace** — every cluster must copy the password Secret into its own namespace at deployment (see the prerequisites in 6.2/8.2): `kubectl get secret mariadb-password -n mariadb -o yaml | kubectl apply -n <cluster-ns> -f -`.

**Measured evidence (verified on a previous deployment; the mechanism is unchanged):** with several clusters coexisting, `sacctmgr show cluster` lists multiple ClusterNames (records of uninstalled clusters remain, RPC=0); `sacct` queries only the local cluster's jobs; `sreport` can report per cluster. The database is currently fresh and empty — the first row appears after the first Slurm cluster deploys. This is also **why `clusterName` must be unique and the operator webhook forbids changing it post-deploy** (the cluster's identity in the accounting database). Implication: multi-cluster experiments get naturally isolated, centrally stored accounting — this chapter's MariaDB is deployed once and serves all clusters.

<a id="c3-3"></a>

### 3.3 Lifecycle of Accounting Data (Viewing and Cleanup)

**Deleting a Slurm cluster does not clean up its accounting data (measured).** `helm uninstall` / deleting the CR only touches K8S objects; slurmdbd has no "cluster deregistration" call — after uninstall, the cluster's `sacctmgr` record remains (RPC=0 = dead cluster), with job history and account associations fully preserved (tables and registry row alike). This is **deliberately conservative design**: the value of accounting is that "the history outlives the cluster".

**While a live cluster exists (sacctmgr, the official path):**

``` bash
# view all historical clusters (including uninstalled ones; RPC=0 = dead cluster)
sacctmgr show cluster                             # or: kubectl -n <cluster-ns> exec <cluster>-controller-0 -c slurmctld -- sacctmgr show cluster

# cleanup (deletes the cluster's registry row and its whole <ClusterName>_* table set — think before you do)
sacctmgr -i remove cluster <ClusterName>
sacctmgr show cluster                             # verify
```

**Query scope of the three commands (easy to confuse):**

| Command | Scope | Reason |
|------|------|------|
| `sacctmgr show cluster` | **all clusters** (live + dead, the full registry) | it queries the shared `cluster_table`, which has no "current cluster" filter — any live cluster can act as the "front desk" for the whole registry |
| `sacct` (e.g. `sacct -X`) | **only the local cluster's** jobs | it reads the local cluster's `<ClusterName>_job_table` set (3.2) |
| `sreport` | local cluster by default | can report other clusters with arguments |

**After all clusters are deleted:** `sacctmgr` needs a live Slurm cluster to run; with none left, query MariaDB directly (the data is all there; measured working 2026-11-21):

``` bash
# historical cluster list: read the registry directly
kubectl -n mariadb exec mariadb-0 -c mariadb -- sh -c \
  'mariadb -u root -p"$MARIADB_ROOT_PASSWORD" slurm_acct_db \
   -e "SELECT name, control_host, control_port, rpc_version, deleted FROM cluster_table;"'

# per-cluster tables (prefix = cluster name): leftover <ClusterName>_* sets = historical clusters
kubectl -n mariadb exec mariadb-0 -c mariadb -- sh -c \
  'mariadb -u root -p"$MARIADB_ROOT_PASSWORD" slurm_acct_db -e "SHOW TABLES;"' | sed 's/_.*//' | sort | uniq -c
```

Pure SQL cleanup is possible (`DELETE FROM cluster_table WHERE name='<ClusterName>'` + `DROP TABLE` on that prefix's table set), but **the safer way is to temporarily install a cluster and use `sacctmgr remove`** — let slurmdbd run its own official cleanup logic instead of hand-deleting and missing related tables.

**Full database reset (say you're redeploying Slinky and all Slurm clusters from scratch):** one command returns the accounting database to its initial state — just drop + recreate the database; **no need to delete clusters one by one**. On first connect, slurmdbd rebuilds all tables automatically (previously measured: a new cluster creates 34 tables on first startup), and the global tables (users, QoS, TRES) reset too — indistinguishable from a fresh deployment:

``` bash
kubectl -n mariadb exec mariadb-0 -c mariadb -- sh -c \
  'mariadb -u root -p"$MARIADB_ROOT_PASSWORD" \
   -e "DROP DATABASE IF EXISTS slurm_acct_db; CREATE DATABASE slurm_acct_db CHARACTER SET utf8;"'
# afterwards, deploying/reinstalling any Slurm cluster makes slurmdbd auto-create the tables and register the ClusterName on first start
```

Choosing: to clean up **one cluster**, use `sacctmgr remove cluster` above (other clusters' history is kept); for a **complete rebuild**, use the full reset (all clusters' accounting history disappears, and all still-live Slurm clusters must be uninstalled first — otherwise slurmdbd rebuilds table structure from cache and old/new data get mixed).

<a id="c3-4"></a>

### 3.4 Components Installed in This Chapter

Objects added to the cluster by this chapter (**all recorded in the `mariadb` namespace** — two Helm releases, the operator, the instance, and derived resources form one database-layer unit; the CRDs themselves are cluster-scoped but the release ledgers share the ns):

| Component | Contents | Notes |
|------|------|------|
| Helm release `mariadb-operator-crds` | 12 CRDs (`*.k8s.mariadb.com`: MariaDB, Backup, Database, User, Grant, etc.); Helm ledger in the `mariadb` ns (same as the operator release) | cluster-scoped objects; uninstalling deletes all MariaDB resources |
| Helm release `mariadb-operator` | 3 Deployments: `mariadb-operator`, `-cert-controller`, `-webhook` (1 pod each) | the operator watches CRs and creates/maintains instances; **its bundled cert-controller manages its own webhook certificate and does not depend on Chapter 4's cert-manager** |
| `MariaDB` CR `mariadb` | hand-written (`medium/mariadb.yaml`) | the operator expands it into the derived resources below |
| Derived workload | StatefulSet `mariadb` (pod `mariadb-0`, single container) | the database itself |
| Derived storage | PVC `storage-mariadb-0` (10Gi, Retain, **no ownerReference** — deleting the CR doesn't cascade-delete the volume) | |
| Derived network | Services `mariadb` (ClusterIP 3306, client entry point), `mariadb-internal` (headless, stable pod DNS) | |
| Derived config | ConfigMaps `mariadb-config` (myCnf), `-default` (operator defaults), `-tls` (TLS enabled but not enforced) | |
| Derived Secrets | `mariadb-root` (root password), `mariadb-password` (**the `slurm` user's password — copy into each Slurm cluster's own ns at deployment**, 3.2), `internal-mariadb`, TLS certificate set (CA/server/client; server cert ~90 days, auto-renewed by the operator) | |
| Derived child CRs | `Database` (`slurm_acct_db`), `User` (`slurm`) + `Grant`, built-in accounts | the operator expands the CR's database/username into standalone resources |

``` bash
# inventory commands (note: kubectl get all doesn't show CM/Secret/PVC/CR — list them explicitly)
kubectl -n mariadb get deploy,sts,pod,svc,pvc,cm,secret
kubectl -n mariadb get mariadb,database,user,grant        # CR instances (mariadbs short name: mdb)
kubectl api-resources --api-group=k8s.mariadb.com          # CRD types (12, with KIND/shortnames/scope)
helm list -A | grep mariadb
```

The 12 CRDs grouped by purpose are in [concepts.md item 8](concepts.md#mariadb-crds); this chapter uses only `mariadbs` and its derived `databases`/`users`/`grants` — the backup group is not configured.

Cleanup: see the commands at the end of 3.1 (delete the CR first, then uninstall the operator, then the CRDs; Retain volumes are deleted manually).

[↑ Back to TOC](#top)

---

<a id="c4"></a>

## 4. Deploying Slinky (the Operator Layer: cert-manager + slurm-operator)

**Goal:** install Slinky's management components (not part of Slurm itself), preparing for the dynamic cluster creation in chapters 6-9. **The installation steps are identical to [basic.md 4.4 steps 1-4](basic.md#c4-4)**; principles in [concepts.md items 1, 3](concepts.md#cert-manager). **Deployed and verified on 2026-11-21.**

The three components installed in this chapter (**CR = Custom Resource**: a CRD adds a new resource type to the K8S API; a CR is one concrete object of that type — the "desired state" you declare, which an operator turns into real resources; see [concepts.md item 1](concepts.md#operator)):

| Component | Location | Function |
|------|------|------|
| cert-manager | `cert-manager`, 3 pods | Issues and auto-renews the HTTPS certificate for the operator's admission webhook. Used only for the one hop where the API server calls the webhook; unrelated to Slurm's internal authentication |
| slurm-operator | `slinky` | The controller: watches `Controller`, `NodeSet`, `LoginSet`, `RestApi`, `Accounting` etc. CRs and turns "desired state" into actual pods/Services/PVCs; also reads and writes cluster state via the Slurm REST API (drains nodes before shrinking, writes node state back into pods) |
| slurm-operator-webhook | `slinky` | Called by the API server when CRs are created/modified, for validation (e.g. rejecting an invalid NodeSet) and defaulting; its certificate is supplied by cert-manager |

<a id="c4-1"></a>

### 4.1 Deployment Steps

``` bash
# 1. the slurm-operator's namespace (cert-manager's ns is created by helm --create-namespace)
kubectl create namespace slinky

# 2. cert-manager — the issuer for the operator webhook's certificate.
#    oci:// pulls the chart straight from the registry, no helm repo add; ns follows the
#    upstream default cert-manager (upstream hardcodes this ns in the official kubectl
#    manifests too — following it is cheapest).
#    --set crds.enabled=true: CRDs install as a sub-chart of this release — the
#    single-release mode (compare the "Helm release ledger" note in chapter 3: cleaner
#    than mariadb-operator's two-release split, and CRDs follow on upgrade)
helm install cert-manager oci://quay.io/jetstack/charts/cert-manager \
  --namespace cert-manager --create-namespace --set crds.enabled=true
kubectl -n cert-manager rollout status deploy --timeout=180s   # wait for all 3 Deployments before installing the operator

# 3. slurm-operator — cert-manager must be installed and its pods ready first (the
#    webhook certificate chain depends on it; otherwise the install fails on missing
#    Issuer/Certificate CRDs); crds.enabled=true, same single-release mode;
#    --version pinned to 1.2.4 (paired with the slurm chart version; on upgrade,
#    read UPGRADE.md for both together)
helm install slurm-operator oci://ghcr.io/slinkyproject/charts/slurm-operator \
  --version 1.2.4 --set crds.enabled=true --namespace slinky
kubectl -n slinky rollout status deploy --timeout=180s
```

<a id="c4-2"></a>

### 4.2 Verification and Component Inventory

Objects added to the cluster by this deployment (each infrastructure layer in its own ns; `helm list -A` shows the whole picture; the vocabulary of both CRD groups in [concepts.md item 9](concepts.md#certmanager-slinky-crds)):

| Component | Location | Notes |
|------|------|------|
| Helm release `cert-manager` | `cert-manager` ns: 3 Deployments (`cert-manager`, `-cainjector`, `-webhook`, 1 pod each) | certificate issuance and renewal (matches the upstream default ns); 6 CRDs (`*.cert-manager.io`) |
| Helm release `slurm-operator` | `slinky` ns: 2 Deployments (`slurm-operator`, `slurm-operator-webhook`, 1 pod each) | 6 CRDs (`*.slinky.slurm.net`) + one Validating and one Mutating webhook configuration |
| Webhook certificate chain | `slinky` ns | created by cert-manager for the operator's webhook: 2 Issuers + 2 Certificates (READY=True); `caBundle` injected into the webhook configurations by cainjector |
| Secrets | `slinky` ns: certificates ×2 + Helm ledgers ×2 | |

Verification (measured 2026-11-21):

| Check | Command | Result |
|------|------|------|
| cert-manager pods | `kubectl -n cert-manager get pods` | all 3 Running |
| operator pods | `kubectl -n slinky get pods` | both Running |
| CRDs | `kubectl get crd \| grep -E "slinky\|cert-manager"` | 6 each |
| webhook certificates | `kubectl -n slinky get issuer,certificate` | 2 Issuers + 2 Certificates, all READY=True |

The operator layer is now ready — Slurm clusters can be described with CRs and created dynamically at any time (chapters 6-9).

``` bash
# inventory
helm list -A
kubectl -n cert-manager get pods; kubectl -n slinky get pods,issuer,certificate,secret
kubectl get crd | grep -E "slinky|cert-manager"
```

[↑ Back to TOC](#top)

---

<a id="c5"></a>

## 5. Building Images (slurmd and login variants)

**Goal:** customize images for the clusters — the `slurmd` and `login` variant families, covering the CPU and both GPU bases. All four versions are built, verified, and pushed: rx-slurm1's (CPU) `:cpu-v2`, `:login-cpu-v1`; rx-slurm2's (GPU) `:b300-v1` (PyTorch CUDA + RDMA userland) and `:mi325x-v1` (ROCm; both images verified on the GPU nodes: GPUs visible, RDMA NICs in the container, NCCL/RCCL allReduce all passing, 2026-11-22). The build method and discipline in this chapter apply to all of them.

**Naming convention:** one Docker Hub repository **`richardxgf/slurm`**, variant names as tags:

| Image | Base | Used for |
|------|------|------|
| `richardxgf/slurm:cpu-v2` | `ghcr.io/slinkyproject/slurmd:26.05-ubuntu26.04` | rx-slurm1's CPU NodeSet (values reference the version tag; the rolling tag `:cpu` always points to the latest but is never referenced) |
| `richardxgf/slurm:login-cpu-v1` | `ghcr.io/slinkyproject/login:26.05-ubuntu26.04` | rx-slurm1's login (same; rolling tag `:login-cpu`) |
| `richardxgf/slurm:b300-v1` | `ghcr.io/slinkyproject/slurmd:26.05-ubuntu26.04` | rx-slurm2's B300 workers (torch CUDA wheels + RDMA userland; rolling tag `:b300`) |
| `richardxgf/slurm:mi325x-v1` | `ghcr.io/slinkyproject/slurmd:26.05-ubuntu26.04` | rx-slurm2's MI325X workers (torch ROCm wheels + RDMA userland; rolling tag `:mi325x`) |

**Build discipline (three rules):** ① **Layer on top of the upstream image** — never install Slurm from scratch (the operator's startup scripts and dynamic-registration parameters depend on the base); ② **the Slurm version is bound to the base** (`26.05` matches the chart appVersion, visible in the tag); ③ **use the upstream's PMIx/PRRTE/OpenMPI, don't reinstall** (avoiding conflicts with srun's `--mpi=pmix_v5`).

<a id="c5-1"></a>

### 5.1 Dockerfiles

Files in `medium/images/`: `Dockerfile.cpu`, `Dockerfile.login-cpu`, `Dockerfile.b300` (CUDA+RDMA, header comments include a point-by-point comparison with DO's official recipe), `Dockerfile.mi325x` (ROCm+RDMA). Highlights:

| Item | `Dockerfile.cpu` | `Dockerfile.login-cpu` |
|----|------------------|-------------------------|
| Layered on top | troubleshooting tools (iproute2/curl/dnsutils) + **pip + torch (CPU wheels) + numpy + mpi4py** + `build-essential libopenmpi-dev` (upstream ships an mpicc wrapper but no gcc/mpi.h — required to compile MPI programs) | the full troubleshooting kit (upstream only has ping; no `ip`/`ss`/`curl`/`dig`/`nc` — confirmed by measurement) + pip |
| Not installed | CUDA/ROCm (useless on a CPU cluster) | **torch** — computation runs on workers; login only does submission/development |
| PEP 668 | pip needs `--break-system-packages` (Ubuntu 26.04) | same |
| Verification layer | build-time `import torch` fail-fast + `mpirun` executable check | `command -v ip curl dig pip3` check |

torch's index uses `--index-url .../whl/cpu` + `--extra-index-url pypi.org` (numpy isn't in torch's repo).

**The two GPU Dockerfiles** (`Dockerfile.b300` / `Dockerfile.mi325x`) are fully isomorphic (same base + pip torch + apt RDMA userland); their header comments include point-by-point comparisons with DO's official recipes (docker/slurmd-cuda, docker/slurmd-rocm). Differences from `:cpu-v2`:

| Item | `Dockerfile.b300` | `Dockerfile.mi325x` |
|----|-------------------|---------------------|
| Python stack | torch **cu130 official wheels** (bundle cudart + NCCL; no apt CUDA toolkit needed) + numpy + mpi4py | torch **rocm7.0 wheels** (bundle the ROCm runtime + RCCL); **must be installed with its own `--index-url`, not mixed with pypi** — otherwise pip picks the highest version number and installs the CUDA build |
| RDMA userland | `libibverbs-dev rdma-core ibverbs-utils infiniband-diags perftest` (ib_write_bw) — the prerequisite for NCCL's IB verbs transport | same (RCCL accepts `NCCL_`-prefixed environment variables; API-compatible) |
| GPU driver/runtime | driver on the host (managed by DOKS, 580.196.07); libcuda/nvidia-smi injected by the NVIDIA container runtime — not in the image | the AMD side has **no runtime injection mechanism**; the entire ROCm userland is in the image; `/dev/kfd`, `renderD*` handed in by the device plugin |
| Verification layer | torch arch list includes Blackwell (sm_100/103 — sm_103 is binary-compatible with sm_100, same major version) + `ibv_devinfo` etc. executable checks | version contains `+rocm` to guard against a CUDA build; the arch list depends on HSA probing GPUs and returns empty on a build machine without AMD GPUs — **gfx942 support is verified post-deploy instead** (measured cap:(9,4) in 8.4) |
| Not installed (yet) | Pyxis/Enroot/nsscache (multi-user/container-job extras; add per the official recipe when needed) | same; also amd-smi/rocminfo (the apt repo has no ubuntu 26.04 build — torch.cuda uses HSA internally and doesn't need them) |

<a id="c5-2"></a>

### 5.2 Building and Pushing

Build commands use **version tags** (principle ② of 5.4; the first push auto-creates the repository):

``` bash
# build (run from the repo root; increment vN when iterating — current versions in 5.5)
docker build -t richardxgf/slurm:cpu-v2        -f medium/images/Dockerfile.cpu       medium/images/
docker build -t richardxgf/slurm:login-cpu-v1  -f medium/images/Dockerfile.login-cpu medium/images/
docker build -t richardxgf/slurm:b300-v1       -f medium/images/Dockerfile.b300      medium/images/
docker build -t richardxgf/slurm:mi325x-v1     -f medium/images/Dockerfile.mi325x    medium/images/

# push
docker push richardxgf/slurm:cpu-v2
docker push richardxgf/slurm:login-cpu-v1
docker push richardxgf/slurm:b300-v1
docker push richardxgf/slurm:mi325x-v1

# (optional) sync the rolling tags, only for docker-pull checks of "latest" — never referenced by values
docker tag richardxgf/slurm:cpu-v2 richardxgf/slurm:cpu && docker push richardxgf/slurm:cpu
docker tag richardxgf/slurm:login-cpu-v1 richardxgf/slurm:login-cpu && docker push richardxgf/slurm:login-cpu
docker tag richardxgf/slurm:b300-v1   richardxgf/slurm:b300   && docker push richardxgf/slurm:b300
docker tag richardxgf/slurm:mi325x-v1 richardxgf/slurm:mi325x && docker push richardxgf/slurm:mi325x
```

Push results (digest, contents) are recorded in the version table in 5.5.

<a id="c5-3"></a>

### 5.3 Verification

``` bash
# local verification (use --entrypoint to inspect contents — the base image's entrypoint
# is a supervisord that stays in the foreground, a plain sh -c gets swallowed)
docker run --rm --entrypoint sh richardxgf/slurm:cpu-v2 \
  -c 'python3 -c "import torch, numpy; print(torch.__version__, numpy.__version__)"; mpirun --allow-run-as-root hostname'
docker run --rm --entrypoint sh richardxgf/slurm:login-cpu-v1 -c 'command -v ip curl dig pip3'
```

Measured: `torch 2.15.0+cpu` + `numpy 2.5.5` import fine, CPU mode confirmed; `mpirun` actually executes (`--allow-run-as-root hostname` passes); login tools all present.

**Two findings from measurement:**

1. **numpy missing:** in the first round with only torch installed, torch warned `Failed to initialize NumPy` — the torch CPU wheels don't bundle numpy; the Dockerfile adds it (that's why `--extra-index-url pypi.org`).
2. **An upstream-image `mpirun --version` blemish:** printing help emits `help-schizo-ompi.txt: No such file` — **present in the base image** (confirmed by comparing the original `slurmd:26.05`), not introduced by our build; actual execution (mpirun hostname) is unaffected. Known blemish, no action needed.

<a id="c5-4"></a>

### 5.4 Using Them in the Cluster (General Principles)

There is exactly one path for a custom image into the cluster: **point the relevant component's `image` field in values at it**. Two principles:

**① Every NodeSet / LoginSet has its own image field, independent of the rest.** Within one values file, compute nodes and login nodes can use entirely different images (different stacks, different iteration cadence) — update whichever component changed, one line at a time.

**② An image's identity is the tag string, not its content.** Helm/operator change detection and K8S scheduling decisions are all driven by the strings in values — **changing the tag is the update; overwriting a pushed tag triggers nothing**. Hence version tags (`:cpu-v2`, `:cpu-v3`…), with rolling tags (`:cpu`) serving only as a "latest" pointer, never referenced by values:

``` bash
# the standard three-step iteration (the same for any cluster, any component)
docker build -t richardxgf/slurm:<variant>-v<N+1> -f <Dockerfile> <dir>
docker push richardxgf/slurm:<variant>-v<N+1>
# change the tag in values: v<N> -> v<N+1>, then:
helm upgrade <release> oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace <ns> -f <values> [-f <overlay>...]
```

On upgrade, the operator's behavior: the image string changes → the pod template hash changes → **rolling replacement** (drain first, then replace; running jobs finish first); zero change on the Slurm side (node names, partitions, accounting untouched). Rollback = change values back to the old tag and upgrade (or `helm rollback`, which reverts everything else too).

**Other notes:** anonymous Docker Hub pulls are rate-limited; if multiple workers pulling a large image in parallel hit the limit, add `imagePullSecrets` (a Docker Hub token) to the values podSpec, or move to DOCR. Bigger images pull slower — GPU images (CUDA/ROCm, easily several GB) especially: watch the pull time on every node after the first.

<a id="c5-5"></a>

### 5.5 Current Versions

| Image (version tag referenced in values) | Digest | Contents |
|------------------------------|--------|------|
| `richardxgf/slurm:cpu-v2` | `sha256:553cc0ef...` | base slurmd 26.05 + troubleshooting tools (iproute2/curl/dnsutils) + **torch 2.15.0+cpu + numpy 2.5.5 + mpi4py** + `build-essential libopenmpi-dev` (mpicc can compile) |
| `richardxgf/slurm:login-cpu-v1` | `sha256:10ce7fad...` | base login 26.05 + full troubleshooting kit (ip/ss/curl/dig/nc) + pip |
| `richardxgf/slurm:b300-v1` | `sha256:c90ade6f...` | base slurmd 26.05 + full RDMA userland + **torch 2.15.0+cu132** (bundles cudart + NCCL 2.30.7); 11.7GB. **Measured on the B300 node**: 8 GPUs visible (sm_103 binary-compatibility confirmed), 8 fabric NICs + 8 HCAs in the container, NCCL 8-GPU allReduce **0.2 ms/iter = 5352 GiB/s** |
| `richardxgf/slurm:mi325x-v1` | `sha256:2dc6c096...` | base slurmd 26.05 + full RDMA userland + **torch 2.10.0+rocm7.0** (bundles the ROCm runtime + RCCL; arch list includes gfx942); 21.4GB. **Measured on the MI325X node**: 8 GPUs visible (capability 9.4 = gfx942 confirmed), 8 fabric NICs + 8 HCAs in the container, RCCL 8-GPU allReduce **27850 GiB/s** (Infinity Fabric) |

When iterating, **increment vN** (`:cpu-v3`…) and update this table; the rolling tags (`:cpu`, `:login-cpu`) always point to the latest build, for `docker pull` checks only — never referenced by values (principle ② of 5.4).

[↑ Back to TOC](#top)

---

<a id="c6"></a>

## 6. Deploying the CPU Slurm Cluster (rx-slurm1)

**Goal:** deploy the first Slurm cluster — **pure CPU** (1 worker on each of the 2 power-pool nodes; why only the power pool: 7.4 ③) — to walk the full chain from the Chapter 4 operator layer (values → CR → operator → pod → dynamic registration → accounting) end to end, paving the way for the GPU cluster (Chapter 8). Naming convention (one ns per cluster): release, clusterName, and namespace are all **`rx-slurm1`**. **Deployed and verified on 2026-11-22** (power-only, 2-worker design; LB IP `138.197.237.54`; the verification checklist fully passed).

<a id="c6-1"></a>

### 6.1 Design

Values in **`medium/rx-slurm1/slurm-values.yaml`** (every block commented). Highlights:

| Item | Value | Notes |
|----|------|------|
| clusterName | `rx-slurm1` | the cluster's identity in the accounting database (same as release/ns; must be unique, 3.2); the operator webhook forbids changing it post-deploy |
| NodeSet | `cpu`: **2 replicas**, 4 vCPU / 12GiB per pod | **power pool only** (the 1.4 reserved pool: `nodeSelector: workload=slurm-cpu-worker` + a toleration for its taint); 2 pods across 2 nodes, naturally one per node. Slurm node names `cpu-0`, `cpu-1`; partitions `cpu` + default `all` |
| Accounting | `accounting.storageConfig` → `mariadb.mariadb.svc` / `slurm_acct_db` / `slurm` | the shared database from chapter 3 (FQDN resolves across namespaces); the password Secret is a 6.2 prerequisite |
| `/shared` | hostPath `/mnt/ds` + `HostToContainer` | chapter 2's shared storage; login and NodeSet configured identically |
| Access | **SSH + LB** (overlay `medium/rx-slurm1/slurm-values-ssh.yaml`: public-key CM mounted as `authorized_keys2` + `LoadBalancer` + source-ranges); `kubectl exec` as the admin fallback | the mechanism is identical to 8.1's (the operator occupies the authorized_keys path, subPath, three-layer security model) — only the LoginSet key is `rx-slurm1` and the CM is the `slurm-ssh-keys` copy in this ns |
| Images | **chapter 5 custom builds**: `richardxgf/slurm:cpu-v2` (workers) / `:login-cpu-v1` (login) | workers carry torch-cpu+numpy+mpi4py+compilers (PMIx/OpenMPI come with the base, see 7.3); login carries troubleshooting tools+pip, no torch — computation runs on workers (the division of labor in 5.1) |

<a id="c6-2"></a>

### 6.2 Prerequisites (one-time)

``` bash
# precondition: the ns (helm install --create-namespace would create it, but copying
# the Secret/CM requires it to exist first)
kubectl create namespace rx-slurm1

# ① The database password Secret, copied into this cluster's ns "rebuild-style"
#    (passwordKeyRef can only reference Secrets in the same ns, 3.2). Use
#    create --from-literal, not get -o yaml | apply — the latter drags the source
#    ns's metadata (namespace/ownerReference) along as residue
kubectl -n rx-slurm1 create secret generic mariadb-password \
  --from-literal=password="$(kubectl -n mariadb get secret mariadb-password -o jsonpath='{.data.password}' | base64 -d)"

# ② The public-key CM, likewise rebuilt (the SSH overlay's authorized_keys2 mount
#    references this ns's CM)
kubectl -n rx-slurm1 create configmap slurm-ssh-keys \
  --from-file=authorized_keys=$HOME/.ssh/pk.pub
```

<a id="c6-3"></a>

### 6.3 Deployment Steps

``` bash
# 1) offline render check (base + SSH overlay, two -f)
helm template rx-slurm1 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm1 \
  -f medium/rx-slurm1/slurm-values.yaml -f medium/rx-slurm1/slurm-values-ssh.yaml > /dev/null && echo render-ok

# 2) install (--create-namespace creates the rx-slurm1 ns along the way)
helm install rx-slurm1 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm1 --create-namespace \
  -f medium/rx-slurm1/slurm-values.yaml -f medium/rx-slurm1/slurm-values-ssh.yaml

# 3) wait for workers (~1-2 minutes)
kubectl -n rx-slurm1 wait --for=condition=Ready pod/rx-slurm1-worker-cpu-0 pod/rx-slurm1-worker-cpu-1 --timeout=300s

# 4) wait for the LB to get a public IP (from <pending> to an IP), then SSH straight into the login node
kubectl -n rx-slurm1 get svc rx-slurm1-login-rx-slurm1
ssh root@<LB IP> 'hostname; sinfo'    # kubectl exec is the admin fallback

# ---------- upgrade (when values change: image iteration cpu-v2 -> cpu-v3, replica changes) ----------
helm upgrade rx-slurm1 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm1 \
  -f medium/rx-slurm1/slurm-values.yaml -f medium/rx-slurm1/slurm-values-ssh.yaml
kubectl -n rx-slurm1 get pods -w      # workers have no sts (6.7); watch the operator's
                                      # rollout directly: drain first, replace after
                                      # running jobs finish (concepts.md item 15)

# ---------- rollback (helm reverts to the previous release version per its ledger; all
#            values changes are undone) ----------
helm history rx-slurm1 -n rx-slurm1              # the REVISION numbers (helm's ledger mechanism, 3.1)
helm rollback rx-slurm1 <N-1> -n rx-slurm1       # roll back to that version; the operator rebuilds pods from the old CR
# note: the statesave PVC is not managed by helm (no ownerReference) — rollback doesn't
# touch it: controller state survives, job queue/node records intact
```

<a id="c6-4"></a>

### 6.4 Verification Results (measured 2026-11-22)

| Check | Result |
|------|------|
| Pods | all 6 Running (controller 2/2, accounting, restapi, login, worker-cpu-0/1 each 2/2) |
| Placement | cpu-0 → power-pw, cpu-1 → power-pg, one per power node (design goal met) |
| Slurm view | `cpu-[0-1]` idle; partitions `cpu` + `all*` (default); Gres=(null) |
| Resource view | `CPUEfctv=4`; `RealMemory=15998`MB (host 16GB vs pod 12Gi — memory over-registration, [concepts.md item 12](concepts.md#resources) — as expected) |
| Accounting | `sacctmgr show cluster`: **`rx-slurm1`** RPC=10.121.0.101:6817 (first registration in the empty database); `sacct` recorded the verification jobs |
| SSH entry | `ssh root@138.197.237.54` lands directly in the login node; `/root/.ssh/` holds two authorized_keys (the operator's + the manual CM's) |
| Custom image | `srun` on a worker: **torch 2.15.0+cpu imports fine** (`:cpu-v2`) |
| Jobs | `srun -N2 hostname` returns cpu-0, cpu-1; verification jobs all COMPLETED in `sacct` |
| `/shared` | login write → both workers read it within 8s (the 2.4 async boundary); first verification after the exec-bit fix |
| PVC | `statesave-rx-slurm1-controller-0` 4Gi Bound |

> **Where the controller's block storage comes from (absent from values = chart default):** the control point is the values' `controller.persistence` block; the chain is values → `Controller` CR's `spec.persistence` → the operator builds the controller StatefulSet's volumeClaimTemplates → PVC `statesave-<clusterName>-controller-0`. Chart defaults: `enabled=true`, `storage: 4Gi`, RWO, **`storageClassName: null` = use the cluster's default StorageClass (here `do-block-storage`, Delete)**. To switch to Retain or resize, set `storageClassName: do-block-storage-retain` / `storage: 8Gi` explicitly in values (changing `storage` only affects newly created PVCs — resizing an existing volume requires manually editing the PVC). The volume holds slurmctld's `StateSaveLocation` (job queue / node state snapshots) — the mechanical root of the rollback note in 6.3 ("controller state survives").

**Runtime archives** (`medium/rx-slurm1/`; re-export after every deploy/upgrade, safe to overwrite):

| File | Contents | Export command |
|------|------|----------|
| `conf/slurm.conf`, `cgroup.conf`, `slurmdbd.conf` | the operator-generated Slurm configs (`StoragePass` stripped from slurmdbd.conf); `gres.conf` **0 bytes is the real state** (a CPU cluster has no GPUs). Analysis in the per-file comments inside conf/ | `kubectl -n rx-slurm1 exec rx-slurm1-controller-0 -c slurmctld -- cat /etc/slurm/slurm.conf` |
| `worker-nodeset.yaml` | the NodeSet CR — the worker's "Deployment equivalent" (6.7), the desired state as-is | `kubectl -n rx-slurm1 get nodeset rx-slurm1-worker-cpu -o yaml` |
| `worker-pod.yaml` | a worker pod's runtime state (placement, POD_CPUS/POD_MEMORY env, evidence for the two names of 6.6) | `kubectl -n rx-slurm1 get pod rx-slurm1-worker-cpu-0 -o yaml` |

Three-layer comparison: values (the desired state, hand-maintained) → NodeSet CR (the chart-rendered final form the operator receives) → pod runtime state (actual placement and status) — diffing layer by layer after an upgrade shows how a values change propagates. All YAMLs are marked "for viewing only — do not apply".

<a id="c6-5"></a>

### 6.5 Network Troubleshooting Inside Login (measured with ping)

One-line mnemonic: **ping only works against pod IPs; probe Services with TCP**.

| Target | ping result | Explanation |
|------|-----------|------|
| A Service's ClusterIP | ❌ 100% loss, **normal** | a ClusterIP is a virtual IP; only TCP/UDP get forwarded to the backing pods — **there is no forwarding rule for ICMP** (true of kube-proxy and Cilium alike). Not a fault; don't debug it as a network problem |
| A pod IP (direct) | ✅ ~2ms | a real address; pod-to-pod fully open |
| A worker's headless FQDN | ✅ | `cpu-0.slurm-workers-<release>.<ns>.svc` → resolves directly to the **pod IP** (headless hands out no VIP), hence pingable; note the Service name pattern is `slurm-workers-<release>` (slurm first) |

``` bash
# troubleshooting routine: ① DNS first -> ② TCP probe -> ③ ping only makes sense against direct pod IPs
getent hosts rx-slurm1-controller.rx-slurm1.svc          # Service name -> VIP (pinging it fails, which is normal)
getent hosts cpu-0.slurm-workers-rx-slurm1.rx-slurm1.svc # headless -> pod IP (pingable)
getent hosts mariadb.mariadb.svc                          # cross-ns FQDN
curl -s -m3 http://rx-slurm1-controller.rx-slurm1.svc:6817 -o /dev/null -w "%{http_code}\n"   # measured 200
nc -zv rx-slurm1-restapi.rx-slurm1.svc 6820               # TCP probe (nc is in :login-cpu)
```

**Resolving other pods' IPs inside login (measured 2026-11-22, all working):**

``` bash
# workers: headless Service, per-pod resolution (pod name = hostname)
getent hosts cpu-0.slurm-workers-rx-slurm1.rx-slurm1.svc    # -> pod IP (headless returns pod IPs directly)

# from nuc, get any pod's IP (or, inside login, after sinfo, to troubleshoot by IP)
kubectl -n rx-slurm1 get pods -o wide                        # POD-IP column
kubectl -n mariadb get pod mariadb-0 -o jsonpath='{.status.podIP}{"\n"}'

# once resolved to a pod IP, ping works everywhere — pod IPs are real addresses, and
# the Cilium overlay allows any protocol pod-to-pod (including ICMP, across
# namespaces). Note pod IPs change when pods are rebuilt: use them only for ad-hoc
# troubleshooting; in configs and scripts always use Service names/FQDNs
```

> **What is `getent`:** "get entries" — query the system administration databases (NSS). `getent hosts <name>` goes through **exactly the same resolution chain as the application** (glibc → /etc/hosts → CoreDNS); its output is the answer that ping/curl/slurmd would actually use. `nslookup`/`dig` instead ask a DNS server directly, bypassing `/etc/hosts` and search-domain completion (short names in K8S rely on the latter) — they can give different answers, and are often not installed in images. For the first troubleshooting question — "does this name resolve?" — getent **splits "name problems" from "network problems" with one cut**: getent ❌ → DNS/spelling/Service-existence problem, no need to ping; getent ✅ → next, curl/nc for TCP. It ships with glibc — always present in every image.

<a id="c6-6"></a>

### 6.6 A Worker's Two Names: Pod Name and Slurm Node Name (measured)

A worker's pod name and Slurm node name are **constructed independently but share the same raw ingredients** (NodeSet key, ordinal, release) — so the node name happens to be the pod name's "tail", rather than being derived from it:

```
NodeSet key: cpu          ordinal: 0          release: rx-slurm1
   │
   ├── pod name = <release>-worker-<key>-<ordinal>   -> rx-slurm1-worker-cpu-0
   │           (the operator creates pods directly; the owner is the NodeSet CR —
   │             there is no intermediate K8S StatefulSet object; "StatefulSet mode"
   │             is only numbering semantics, 6.7)
   └── Slurm node name = <key>-<ordinal>              -> cpu-0
               (the operator sets spec.hostname explicitly; slurmd registers under it)
```

The runtime YAML is archived at `medium/rx-slurm1/worker-pod.yaml` (`kubectl get pod ... -o yaml` verbatim; for viewing only, do not apply — it contains operator-managed fields. Points of interest: `metadata.name` vs `spec.hostname`, the POD_CPUS/POD_MEMORY env, nodeSelector `workload=slurm-cpu-worker`, toleration).

rx-slurm1's name mapping (current 2-replica design):

| Pod name | spec.hostname | Slurm node |
|--------|---------------|-----------|
| rx-slurm1-worker-cpu-0 | cpu-0 | cpu-0 |
| rx-slurm1-worker-cpu-1 | cpu-1 | cpu-1 |

Three points: ① **the ordinal is shared** — the operator builds pod name and hostname from the same ordinal, one-to-one; ② **neither references the other** — two parallel formulas over the same ingredients; renaming the release changes only pod names, node names stay (6.7's management mechanism + 6.6's naming mechanism); ③ conversion mnemonic: **K8S name → strip the `<release>-worker-` prefix = Slurm node name**; add it back for the reverse. That `getent hosts cpu-0.slurm-workers-rx-slurm1...` resolves inside login (6.5) works precisely because of the `spec.hostname` + headless Service pairing.

<a id="c6-7"></a>

### 6.7 Who Manages Workers: NodeSet Holds Pods Directly (No StatefulSet)

**A worker pod's ownerReference points straight at the NodeSet CR** — `rx-slurm1-worker-cpu-0..1` are owned by `NodeSet/rx-slurm1-worker-cpu`; there is **no** corresponding StatefulSet object in the namespace (controller/accounting do have StatefulSets; workers don't).

Two common misconceptions cleared up:

1. **"StatefulSet mode" ≠ a StatefulSet object.** A NodeSet's `scalingMode: StatefulSet` is only **numbering semantics** — ordinal-suffixed pod names, stable identity, shrinking deletes the highest ordinals first — all implemented by the operator itself, without going through the K8S StatefulSet controller.
2. **Pod self-healing is also done by the operator.** No sts controller rebuilds them — when a pod is deleted, the operator's control loop notices the missing replica and creates a new one directly (basic.md 4.11.4 measured ~45s recovery — this is that path).

**What changes for troubleshooting:** when a worker misbehaves, don't look for a sts — `kubectl -n rx-slurm1 get nodeset` (replicas/status) + `kubectl get pods` is the entire management plane; change replicas with `kubectl scale nodeset/...` (the CR's scale subresource), not `scale sts`.

Archived comparison (`medium/rx-slurm1/`): `worker-nodeset.yaml` = desired state (the NodeSet CR, the "Deployment equivalent"); `worker-pod.yaml` = runtime snapshot.

<a id="c6-8"></a>

### 6.8 Cleanup (when needed)

``` bash
helm uninstall rx-slurm1 -n rx-slurm1
kubectl -n rx-slurm1 delete pvc statesave-rx-slurm1-controller-0   # helm doesn't delete it; do it manually
kubectl delete ns rx-slurm1
# accounting data remains in MariaDB (a rx-slurm1 row with RPC=0 in cluster_table); handle per 3.3
```

[↑ Back to TOC](#top)

---

<a id="c7"></a>

## 7. rx-slurm1 Application Tests: Cross-Node AllReduce

> On rx-slurm1 (2× power workers) do one thing — **1 GiB float32 allReduce, across 2 nodes** — implemented with three distributed stacks, comparing bandwidth. All measured 2026-11-22; scripts, code, and outputs in `/shared/rx-slurm1-test/` (Spaces), synced back to the repo at `medium/rx-slurm1-test/`.

<a id="c7-1"></a>

### 7.1 The Three Experiments and Overall Conclusions

| # | Experiment | Launch | Result |
|---|------|----------|------|
| 1 | PyTorch allReduce | **torchrun** (c10d rendezvous, elastic agent) | 5163 ms/iter, 0.19 GiB/s |
| 2 | PyTorch allReduce (same code as 1) | **plain srun** (torch-native `init_method=tcp://`, no elastic agent) | 5117 ms/iter, **0.20 GiB/s** |
| 3 | MPI allReduce | **srun --mpi=pmix_v5** + mpi4py (OpenMPI) | 7786 ms/iter, 0.13 GiB/s |

**Overall conclusions (three):**

1. **The bandwidth bottleneck is the network, not the framework:** both torch launches ~0.2 GiB/s, mpi4py 0.13 GiB/s — all running over pod eth0 → Cilium TCP (virtio NICs + overlay); this ~0.2 GiB/s is the order of magnitude of the current TCP path. The ±50% spread between frameworks is different allreduce algorithms/buffer implementations, not the essence.
2. **The elastic agent (torchrun) adds no bandwidth cost** (5163 vs 5117 ms, noise level) — its value is fault-tolerance/restart semantics; for short jobs on a stable cluster, the plain-srun version is simpler.
3. **This is the baseline for the GPU cluster's RDMA tests:** future NCCL/RCCL over the fabric NICs (chapter 8+) should be an order of magnitude or more faster; compare directly against these numbers then.

**Correctness verification, unified:** the seed includes the rank (or the initial value = rank+1); the reduce passes if both ranks' sample values agree (all three experiments passed).

**How to run** (from nuc, into login):

``` bash
# on nuc: SSH straight into the login node (the LB IP changes per deploy; kubectl -n rx-slurm1 get svc)
ssh root@<LB IP>

# on login: submit and watch the three experiments (scripts already in /shared/rx-slurm1-test/;
# if the cluster was reinstalled, sync them up first)
cd /shared/rx-slurm1-test
sbatch ar_1g.sbatch        # experiment 1: torchrun        -> output ar-1g-<jobid>.out
sbatch ar_srun.sbatch      # experiment 2: plain srun     -> ar-srun-<jobid>.out
sbatch mpi_ar.sbatch       # experiment 3: mpi4py         -> mpi-ar-<jobid>.out

# watch
squeue                                    # queue/run state (R=running, PD=waiting for resources)
tail -f /shared/rx-slurm1-test/ar-1g-*.out   # live output (visible after ~8s propagation)
sacct -X                                  # accounting (State should be COMPLETED)

# interactive single run (no sbatch; good for debugging)
srun -N2 --ntasks-per-node=1 python3 /shared/rx-slurm1-test/allreduce_1g_srun.py
```

<a id="c7-2"></a>

### 7.2 Experiments 1+2: PyTorch allReduce (torchrun vs. plain srun)

**Code** (`allreduce_1g.py` / `allreduce_1g_srun.py`, fully commented): 1 GiB float32 per rank, 1 warmup + 5 timed `all_reduce` calls, printing algbw/busbw (busbw = algbw × 2(N-1)/N; equal at 2 ranks). **The full comparison of the two launch styles** (the essence: who organizes the N processes):

| | torchrun version | plain srun version |
|---|-------------|------------|
| Middleman | **torchrun (elastic agent)** — srun starts one torchrun per node, which starts the local python | **none** — srun starts python directly; one process per rank |
| Rendezvous | torch's own c10d (TCPStore, `--rdzv-backend=c10d --rdzv-endpoint=$HEAD:29511`) | torch-native `init_method="tcp://$MASTER_ADDR:$MASTER_PORT"` — `init_process_group` connects to the master directly |
| rank/world source | injected by torchrun: `RANK`/`WORLD_SIZE` | injected by srun: `SLURM_PROCID`/`SLURM_NTASKS`; MASTER_ADDR passed via an sbatch `export` |
| Launch command | `srun torchrun --nnodes=2 --nproc-per-node=1 ...` | `srun python3 ...` (**no --mpi flag needed** — torch doesn't consume PMIx) |
| Fault tolerance | ✅ elastic: if a rank dies, the agent can restart/shrink (`--max-restarts`); supports dynamic membership | ❌ one dead rank kills the whole job; requeue via Slurm's `--requeue` |
| Fits | long training, flaky nodes, elastic semantics | short jobs/benchmarks; one less layer of dependencies |

**Submission scripts** (`ar_1g.sbatch` / `ar_srun.sbatch`: `-N2 --ntasks-per-node=1 --cpus-per-task=2 --mem=6G`). The plain-srun version's key line: in the sbatch, `export MASTER_ADDR=$(scontrol show hostnames ... | head -n1)` — srun inherits the exported environment, so every rank gets it.

Measured (jobs 7, 12, cpu-0 + cpu-1): both versions identical bandwidth (0.19 / 0.20 GiB/s); sample `61.1300` in both (correctness agreement — same seed strategy). **The only remaining selection criterion is "do you want fault tolerance" — bandwidth has been proven identical.**

```
torchrun: sbatch -> srun -> torchrun(node A) -+ c10d group +- python(rank0)
                          +-> torchrun(node B) +          +-> python(rank1)
plain srun: sbatch -> srun -> python(rank0) -+ tcp:// direct to master
                          +-> python(rank1) +
```

In essence: torchrun is a "traveling distributed manager" (rendezvous, env injection, fault tolerance — all bundled); the plain-srun version does those by hand. **The only remaining selection criterion is "do you want fault tolerance" — bandwidth has been proven identical.**

<a id="c7-3"></a>

### 7.3 Experiment 3: MPI allReduce (mpi4py, srun --mpi=pmix_v5)

**Code** (`mpi_allreduce_1g.py`): a numpy buffer + `MPI.IN_PLACE` `Allreduce` (much faster than mpi4py's object-level allreduce — the latter pickles per element); initial value rank+1 (after SUM: 3 → 6 → 12… doubling; the sample verifies exactly: 96.0 after 5 iterations ✓).

**Submission script** (`mpi_ar.sbatch`): `srun --mpi=pmix_v5 python3 ...` — pmix_v5 is srun's PMIx plugin, starting the MPI processes with the base image's bundled PMIx/PRRTE (cleaner than nesting mpirun inside srun).

Measured (job 9): 7786 ms/iter, 0.13 GiB/s, both ranks' samples agree (96.0) — ~50% slower than torch (implementation difference, conclusion 1 of 7.1).

<a id="c7-4"></a>

### 7.4 Pitfalls Hit During the Experiments (measured record)

**① Propagation delay for new directories (job 5 failed — the sharpest case of 2.4):** on login, `mkdir + write script` then **immediately** sbatch — the workers' directory cache hadn't seen the new directory yet → `No such file or directory` → the torchrun rendezvous fails in cascade. **The first-appearance delay is worst for new directories** — wait ~8s after writing, or check first with `srun ls` before submitting.

**② Don't write complex scripts over SSH heredoc (job 11 failed):** f-string quote escaping got eaten by the shell → SyntaxError. The right way: **write locally → upload with `rclone copyto <local> ds:rs-hpc/rx-slurm1-test/<file>`** (Spaces is /shared, bypassing pitfall ① as a bonus).

**③ Three configuration-level pitfalls (fixed before this round of experiments; details in the respective sections):** upstream image missing compilers/headers (→ added in `:cpu-v2`, 5.1); overwriting a single tag triggers no rollout (→ the version-tag scheme, 5.4); INVALID_REG for cross-pool NodeSets (→ the power-only design, 6.1).

**Result file inventory** (`medium/rx-slurm1-test/`, 9 files): 3 code files (fully commented) + 3 sbatch scripts + 3 output rounds (including the complete logs of the 2 failures — evidence for pitfalls ①②).

[↑ Back to TOC](#top)

---

<a id="c8"></a>

## 8. Deploying the GPU Slurm Cluster (rx-slurm2)

**Goal:** deploy the GPU Slurm cluster — two GPU NodeSets, B300×8 + MI325X×8, custom images (chapter 5's `:b300-v1` / `:mi325x-v1`), **no CPU/MEM limits, GPU/RDMA via the device plugins**, Multus passthrough of the fabric NICs. Naming convention (one ns per cluster): release, clusterName, and namespace are all **`rx-slurm2`**. **Deployed and verified on 2026-11-22** (LB IP `167.172.10.224`; the verification checklist fully passed).

Differences from rx-slurm1 (chapter 6, the CPU cluster):

| | rx-slurm1 | rx-slurm2 (this chapter) |
|---|---|---|
| NodeSets | `cpu`×2 (power pool) | `b300`×1 + `mi325`×1 (one per GPU pool) |
| Images | `:cpu-v2` / `:login-cpu-v1` | **`:b300-v1`** / **`:mi325x-v1`** / `:login-cpu-v1` |
| CPU/MEM limits | 4 cores / 12GiB | **none set** — Slurm sees the host in full (CPUEfctv=224/160, RealMemory=actual) |
| GPUs | none | `nvidia.com/gpu: 8` / `amd.com/gpu: 8` |
| RDMA | none | **Multus-annotation passthrough of 8 fabric NICs** (NADs deployed in 1.8) |
| gres.conf | none | 8 GPU device paths (measured in 1.7) |

<a id="c8-1"></a>

### 8.1 Design

Values in **`medium/rx-slurm2/slurm-values.yaml`** (every block commented) + SSH overlay `medium/rx-slurm2/slurm-values-ssh.yaml`. Highlights:

| Item | Value | Notes |
|----|------|------|
| clusterName | `rx-slurm2` | identity in the accounting database (same as release/ns, 3.2) |
| **B300 NodeSet** | 1 replica, image `:b300-v1`, GPUs `nvidia.com/gpu: 8` + **rdma/fabric resources** (same numbers as the Multus annotation), **no CPU/MEM**, Multus annotation attaching 8 `roce-net-fabric*-rail-optimized` NADs | Slurm node name `b300-0`, partition `b300`; full resources + **the RDMA dual layer**: resources = verbs device files, annotation = netdev+ULA |
| **MI325X NodeSet** | 1 replica, image `:mi325x-v1`, GPUs `amd.com/gpu: 8` + **rdma/fabric resources** (same dual layer), **no CPU/MEM**, Multus annotation attaching 8 `roce-net-fabric*` NADs (rail-only) | Slurm node name `mi325-0`, partition `mi325` |
| gres.conf | B300: `/dev/nvidia0-7`; MI325X: `renderD128,136,...,184` | device paths measured in 1.7 |
| Accounting | `mariadb.mariadb.svc` (cross-ns FQDN) + Secret copy | chapter 3's shared database |
| `/shared` | hostPath `/mnt/ds` | chapter 2's shared storage |
| Access | SSH + LB overlay (rx-slurm2-specific); `kubectl exec` as fallback | same mechanism as 6.1/7.1 |
| Login image | `:login-cpu-v1` | the login needs no GPU |

**What "no CPU/MEM limits" means:** this is the "full-ownership" mode — the pod declares no CPU/MEM requests/limits → the operator passes no `POD_CPUS`/`POD_MEMORY` → slurmd probes the host directly → **Slurm's `CPUEfctv` = 224/160 (full), `RealMemory` = 3.4TB/1.2TB (actual)**, and in-node resource scheduling is delegated to Slurm's cgroups; rx-slurm1's 4-core/12GiB limits are the "partitioned" mode. The trade-offs of the two modes, the exclusivity precondition (GPU requests naturally keep ordinary pods off), and why devices are still requested through K8S are in [concepts.md item 12](concepts.md#resources).

**rdma/fabric resources + Multus annotation = the RDMA dual layer** (the two mechanisms of 1.7/1.8, both required in this chapter; the test-server yaml is isomorphic):
- `rdma/fabric*` resource requests = getting the `/dev/infiniband/uverbs*` device files (RDMA verbs direct access)
- the Multus NAD annotation = **moving the fabric NICs (netdev + ULA address) into the pod** (RoCE needs IP)
- both layers needed — that's exactly how the test-server (verified in 1.8) does it

<a id="c8-2"></a>

### 8.2 Prerequisites (one-time)

``` bash
kubectl create namespace rx-slurm2

# ① the database password Secret (passwordKeyRef references this ns)
kubectl -n rx-slurm2 create secret generic mariadb-password \
  --from-literal=password="$(kubectl -n mariadb get secret mariadb-password -o jsonpath='{.data.password}' | base64 -d)"

# ② the public-key CM (the SSH overlay's authorized_keys2 mount references this ns)
kubectl -n rx-slurm2 create configmap slurm-ssh-keys \
  --from-file=authorized_keys=$HOME/.ssh/pk.pub
```

<a id="c8-3"></a>

### 8.3 Deployment Steps

``` bash
# 1) offline render check
helm template rx-slurm2 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm2 \
  -f medium/rx-slurm2/slurm-values.yaml -f medium/rx-slurm2/slurm-values-ssh.yaml > /dev/null && echo render-ok

# 2) install
helm install rx-slurm2 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm2 --create-namespace \
  -f medium/rx-slurm2/slurm-values.yaml -f medium/rx-slurm2/slurm-values-ssh.yaml

# 3) wait for workers (GPU images are large; pulls can take minutes)
kubectl -n rx-slurm2 wait --for=condition=Ready \
  pod/rx-slurm2-worker-b300-0 pod/rx-slurm2-worker-mi325-0 --timeout=600s

# 4) wait for the LB IP -> SSH
kubectl -n rx-slurm2 get svc rx-slurm2-login-rx-slurm2
ssh root@<LB IP> 'hostname; sinfo'

# upgrade (when values change):
helm upgrade rx-slurm2 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm2 \
  -f medium/rx-slurm2/slurm-values.yaml -f medium/rx-slurm2/slurm-values-ssh.yaml

# rollback:
helm history rx-slurm2 -n rx-slurm2
helm rollback rx-slurm2 <N-1> -n rx-slurm2
```

<a id="c8-4"></a>

### 8.4 Verification Results (measured 2026-11-22)

| Check | B300 | MI325X |
|------|------|--------|
| Pod | `rx-slurm2-worker-b300-0` 2/2 Running | `rx-slurm2-worker-mi325-0` 2/2 Running |
| Slurm view | `b300-0` idle, `Gres=gpu:b300:8` | `mi325-0` idle, `Gres=gpu:mi325x:8`; partitions `b300`, `mi325`, `all*` (default) |
| **Full CPU/MEM** | `CPUEfctv=224`, `RealMemory=3612499`MB (host in full, **no over-registration**) | `CPUEfctv=160`, `RealMemory=1290086`MB |
| GPUs | `nvidia-smi -L` **8 × B300**; torch `cuda:True, devices:8` | torch `cuda:True, devices:8, cap:(9,4)`=gfx942 |
| **fabric NICs** | **8 UP** (fabric0/2/4/6/8/10/12/14 rail-optimized) | **8 UP** (fabric0-7 rail-only) |
| **RDMA verbs** | `ibv_devinfo -l` **20 HCAs**, `/dev/infiniband/uverbs*` 20 | **8 HCAs**, uverbs 8 |
| `/shared` | login write → both nodes read within 8s (2.4 boundary) | |
| Accounting | `sacctmgr`: **`rx-slurm2`** RPC=10.121.0.139 (coexisting with rx-slurm1 — 3.2's multi-cluster sharing) | |
| SSH | `ssh root@167.172.10.224` lands directly in the login node | |
| PVC | `statesave-rx-slurm2-controller-0` 4Gi Bound | |

**Runtime archives** (`medium/rx-slurm2/`; re-export after a reinstall, safe to overwrite):

| File | Contents | Export command |
|------|------|----------|
| `conf/` (slurm.conf 1101 lines + gres.conf 358 + cgroup.conf + slurmdbd.conf) | the operator-generated Slurm configs (`StoragePass` stripped from slurmdbd.conf) | `kubectl exec rx-slurm2-controller-0 -c slurmctld -- cat /etc/slurm/...` |
| `worker-b300-nodeset.yaml` (127 lines) | the B300 NodeSet CR — with the Multus NAD annotations (ns-prefixed), rdma/fabric resources, GPU requests | `kubectl get nodeset rx-slurm2-worker-b300 -o yaml` |
| `worker-b300-pod.yaml` (656 lines) | the B300 worker's runtime state — fabric NIC mounts, RDMA devices, env | `kubectl get pod rx-slurm2-worker-b300-0 -o yaml` |
| `worker-mi325-nodeset.yaml` (123 lines) | the MI325X NodeSet CR (same structure as B300's; rail-only NADs + amd.com/gpu) | `kubectl get nodeset rx-slurm2-worker-mi325 -o yaml` |
| `worker-mi325-pod.yaml` (630 lines) | the MI325X worker's runtime state | `kubectl get pod rx-slurm2-worker-mi325-0 -o yaml` |

Compared against `medium/rx-slurm1/conf/` (the CPU cluster), the per-cluster slurm.conf differences are visible (clusterName, NodeSet definitions).

**Getting into the GPU workers for debugging:**

``` bash
kubectl -n rx-slurm2 exec -it rx-slurm2-worker-b300-0  -c slurmd -- bash   # B300 (NVIDIA)
kubectl -n rx-slurm2 exec -it rx-slurm2-worker-mi325-0  -c slurmd -- bash   # MI325X (AMD)
```

Inside is the full GPU environment (8 cards + fabric NICs + RDMA devices + torch) — `nvidia-smi -L` / `ibv_devinfo` / `python3 -c "import torch; ..."` all work directly. Don't omit `-c slurmd` — the pod has slurmd + logfile containers.

**Pitfalls hit during deployment (two; recorded in the values comments too):**

1. **The Multus annotation in the wrong field:** the first version put it under `podSpec.annotations` — the chart's `podSpec` carries only the spec; `metadata` (where annotations live) is a **sibling field**, `nodesets.b300.metadata.annotations` (confirmed in the chart source, `nodeset-cr.yaml` lines 11/18: `$metadata` and `$podSpec` render the pod template's metadata/spec respectively).
2. **The NAD namespace prefix:** the NADs live in the `default` ns, the pod in `rx-slurm2` — without a prefix, Multus looks for the NAD in the **pod's own ns** → `FailedCreatePodSandBox: cannot find a network-attachment-definition`. Fix: write `default/roce-net-fabric0-rail-optimized` in the annotation. **This is the first cross-ns cost of the "one namespace per cluster" convention** — the test-server, being in default, needed no prefix; rx-slurm2 does.

<a id="c8-5"></a>

### 8.5 Cleanup (when needed)

``` bash
helm uninstall rx-slurm2 -n rx-slurm2
kubectl -n rx-slurm2 delete pvc statesave-rx-slurm2-controller-0
kubectl delete ns rx-slurm2
# accounting data remains (rx-slurm2 with RPC=0 in cluster_table); handle per 3.3
```

[↑ Back to TOC](#top)

---

<a id="c9"></a>

## 9. rx-slurm2 Application Tests: GPU AllReduce

> Run **NCCL/RCCL AllReduce** on rx-slurm2's GPU nodes, against chapter 7 (the CPU cluster's pod TCP ~0.2 GiB/s). Scripts/code/outputs in `/shared/rx-slurm2-test/`, synced back to the repo at `medium/rx-slurm2-test/`.

<a id="c9-1"></a>

### 9.1 Test Plan and Results

| # | Test | Node | GPUs | per-rank tensor | Launch | Result |
|---|------|------|-----|--------------|------|------|
| 1 | **B300 8-GPU NVLink AllReduce** | b300-0 | B300×8 | **16 GiB** float32 | sbatch + mp.spawn (NCCL) | **445.73** algbw / **780.02 GiB/s** busbw (35.9 ms/iter) |
| 2 | **MI325X 8-GPU IF AllReduce** | mi325-0 | MI325X×8 | **16 GiB** float32 | sbatch + mp.spawn (RCCL) | **169.95** algbw / **297.41 GiB/s** busbw (94.1 ms/iter) |
| 3 | **Cross-node CPU TCP AllReduce** | b300-0 + mi325-0 | CPU-only (--gres=gpu:0) | **1 GiB** float32 | sbatch + srun (gloo/eth0) | **0.64 GiB/s** busbw (1573.7 ms/iter) |

**Against chapter 7 (same operation, different substrate):**

| Environment | Substrate | busbw |
|------|------|-------|
| Chapter 7 rx-slurm1 CPU (2-node pod TCP, 4-core/pod limit) | Cilium overlay | 0.20 GiB/s |
| **Chapter 9 rx-slurm2 CPU** (cross-node b300↔mi325, **unlimited cores**) | Cilium overlay (same network path) | **0.64 GiB/s** |
| **Chapter 9 B300 8-GPU** (NCCL/NVLink) | NVLink domain | **780.02 GiB/s** |
| **Chapter 9 MI325X 8-GPU** (RCCL/Infinity Fabric) | IF domain | **297.41 GiB/s** |
| GPU vs. CPU TCP speedup | — | **~460× (MI325X IF) / ~1220× (B300 NVLink)** |

**Overall conclusions (three):**

1. **In-GPU-domain communication (NVLink / IF) is 460-1200× faster than CPU TCP** — the "RDMA is the next step" flag from 7.1 conclusion 3 is half-fulfilled in this chapter: in-domain fast interconnects are now measured; cross-node fabric RDMA (NCCL/RCCL over the Multus-passthrough NICs, b300-0 ↔ mi325-0) remains the next step.
2. **B300's NVLink is 2.6× faster than MI325X's IF** (both being 8-GPU in-domain allReduce — a hardware difference).
3. **The gloo implementation is also part of the TCP bottleneck:** rx-slurm2's cross-node TCP (0.64 GiB/s) is **3.2× faster** than rx-slurm1's (0.20 GiB/s) — same Cilium overlay, same gloo protocol, same 1 GiB tensor; the difference is **CPU core count** (rx-slurm2 unlimited = 224/160 cores vs rx-slurm1's 4-core/pod limit; gloo's allreduce is multi-threaded, more cores more bandwidth). The network is not the only TCP bottleneck — **the implementation is too**.

**Correctness verification:** experiment 3 is unified with chapter 7 (initial value rank+1; passing = both ranks' samples agree — measured `96.0` in both ✓); experiments 1/2 use 16 GiB tensors without a printed sample, verified instead by 5 allReduce calls without error + the `8-GPU OK` tail line (an NCCL/RCCL error or hang can't reach that line).

**How to run** (from nuc, into login):

``` bash
# on nuc: SSH straight into rx-slurm2's login node (the LB IP changes per deploy)
ssh root@<LB IP>          # find it with kubectl -n rx-slurm2 get svc

# on login: submit and watch the three experiments (scripts already in /shared/rx-slurm2-test/)
cd /shared/rx-slurm2-test
sbatch b300_ar_16g.sbatch      # experiment 1: B300 NVLink   -> b300-ar-<jobid>.out
sbatch mi325_ar_16g.sbatch     # experiment 2: MI325X IF    -> mi325-ar-<jobid>.out
sbatch rx2_cpu_tcp.sbatch      # experiment 3: CPU TCP cross-node -> cpu-tcp-ar-<jobid>.out

# watch
squeue                                       # queue/run state
tail -f /shared/rx-slurm2-test/b300-ar-*.out    # live output (allow ~8s propagation)
sacct -X                                     # accounting

# interactive single run (debugging)
srun -p b300 -N1 --gres=gpu:8 python3 /shared/rx-slurm2-test/b300_ar_16g.py   # needs export MASTER_ADDR

# into the GPU workers for debugging
kubectl -n rx-slurm2 exec -it rx-slurm2-worker-b300-0  -c slurmd -- bash   # B300
kubectl -n rx-slurm2 exec -it rx-slurm2-worker-mi325-0  -c slurmd -- bash   # MI325X
```

<a id="c9-2"></a>

### 9.2 Test Code and Submission Scripts

**Code ×3** (fully commented), one shared skeleton: initial value rank+1, 1 warmup + 5 timed `all_reduce` calls, printing algbw/busbw (busbw = algbw × 2(N-1)/N). The three differ in tensor, backend, and process organization:

| | Experiment 1 `b300_ar_16g.py` | Experiment 2 `mi325_ar_16g.py` | Experiment 3 `rx2_cpu_tcp_1g.py` |
|---|---|---|---|
| Tensor | 16 GiB float32 per rank, `device="cuda"` | same | 1 GiB float32 per rank (CPU tensor) |
| Backend | `"nccl"` → NVLink domain | also `"nccl"` — **RCCL accepts the nccl backend name** (torch+rocm maps NCCL calls to RCCL), actually running over IF | `"gloo"` → pod eth0 TCP |
| Process organization | `mp.spawn` forks 8 children (one per GPU), `env://` protocol | same | **no mp.spawn** — srun starts 1 process per node; the rank comes from `SLURM_PROCID` (across nodes the processes belong to Slurm — isomorphic to 7.2's plain srun) |
| Sample print | none (large tensor; the `OK` tail line is the verification) | same | yes (`96.0` ✓, both ranks agree) |

**Submission scripts ×3** — key lines compared (full files in `medium/rx-slurm2-test/`):

``` bash
# experiments 1/2 (single-node GPU; the two sbatch scripts differ only in partition/port/script):
# mp.spawn's env:// protocol needs MASTER_ADDR; localhost is enough on a single node;
# --mem=0 = unlimited memory (consistent with the values' "no CPU/MEM"; Slurm sees full RealMemory)
#SBATCH --partition=b300 -N 1 --ntasks-per-node=1 --gres=gpu:8 --cpus-per-task=8 --mem=0
export MASTER_ADDR=127.0.0.1
export MASTER_PORT=29516                       # the MI325X version uses 29517
python3 /shared/rx-slurm2-test/b300_ar_16g.py  # mp.spawn forks internally; no srun

# experiment 3 (cross-node CPU): MASTER_ADDR from the first node of the nodelist
# (the same key line as 7.2's plain-srun version); launched by srun, with a grep
# guard confirming MASTER_ADDR propagated to the ranks' environment
#SBATCH --partition=all -N 2 --ntasks-per-node=1 --gres=gpu:0 --cpus-per-task=2 --mem=4G
export MASTER_ADDR=$(scontrol show hostnames $SLURM_JOB_NODELIST | head -n1)
srun --mpi=pmix_v5 bash -c \
  "env | grep -q MASTER_ADDR && python3 /shared/rx-slurm2-test/rx2_cpu_tcp_1g.py"
```

Experiment 3's measured placement was `mi325-0 + b300-0` (`--gres=gpu:0` explicitly asks for no GPUs, running a CPU-only job on the two GPU nodes) — exactly the same node pair that the future cross-node RDMA run will use.

<a id="c9-3"></a>

### 9.3 Pitfalls Hit During the Experiments (measured record)

**① `mp.spawn` needs `MASTER_ADDR` (job 32 failed):** without it in the sbatch, all 8 child processes die with `ValueError: MASTER_ADDR expected, but not set` — a requirement of `init_process_group(env://)`, not something a sbatch environment provides. `127.0.0.1` suffices on a single node (7.2's plain-srun version gets the first node name via `scontrol` for the cross-node case; both styles were measured in this chapter).

**② `HSA_OVERRIDE_GFX_VERSION` backfires (job 35 failed):** the first MI325X submission set `HSA_OVERRIDE_GFX_VERSION=9.42` trying to silence the `amdgpu.ids` warning — all 8 `mp.spawn` children died with `RuntimeError: No HIP GPUs are available` (the HSA runtime refused to initialize). MI325X is gfx942 and properly recognized by ROCm — **no override needed, and setting it is harmful**; after removing it, job 36 passed completely. **Lesson: use `HSA_OVERRIDE_GFX_VERSION` only when a GPU is not recognized by ROCm; on a recognized GPU it breaks things.** The `amdgpu.ids` warning remains (harmless).

**③ Configuration-level pitfalls (fixed at deployment; details in [8.4 ①②](#c8-4)):** the Multus annotation belongs in `metadata.annotations` (not `podSpec`) — that's [8.4 ①](#c8-4); NAD references carry the ns prefix (`default/roce-net-fabric*`) — that's [8.4 ②](#c8-4).

**Result file inventory** (`medium/rx-slurm2-test/`, 11 files): 3 code + 3 sbatch + 5 output rounds (including the complete logs of the 2 failures — jobs 32/35, evidence for pitfalls ①②).

[↑ Back to TOC](#top)

---

<a id="appendix"></a>

## Appendix: Measured Command Outputs

Raw outputs referenced by the body text (unabridged), for cross-checking and troubleshooting comparison.

### A.1 Node and Resource Inventory (2026-11-22, nuc, `kubectl`)

Node pools and instance types (the live state of the 1.5 table; the GPU columns correspond to the 1.7 inventory — allocatable is exactly what the NodeSet values request from):

```
$ kubectl get nodes -L doks.digitalocean.com/node-pool,node.kubernetes.io/instance-type
NAME                       STATUS    ROLES    AGE   VERSION   NODE-POOL           INSTANCE-TYPE
rs-b300x8-pool-36cdu7      Ready     <none>   30h   v1.36.6   rs-b300x8-pool      gpu-b300x8-2304gb-fabric-contracted
rs-cpu-pool-36cduc         Ready     <none>   30h   v1.36.6   rs-cpu-pool         s-4vcpu-16gb-320gb-intel
rs-cpu-pool-36cduu         Ready     <none>   30h   v1.36.6   rs-cpu-pool         s-4vcpu-16gb-320gb-intel
rs-mi325x8-pool-36cdum     Ready     <none>   30h   v1.36.6   rs-mi325x8-pool     gpu-mi325x8-2048gb-fabric-contracted
rs-power-cpu-pool-3677pg   Ready     <none>   27h   v1.36.6   rs-power-cpu-pool   s-8vcpu-16gb-intel
rs-power-cpu-pool-3677pw   Ready     <none>   27h   v1.36.6   rs-power-cpu-pool   s-8vcpu-16gb-intel

$ kubectl get nodes -o custom-columns='NAME:.metadata.name,NVIDIA:.status.allocatable.nvidia\.com/gpu,AMD:.status.allocatable.amd\.com/gpu'
NAME                       NVIDIA   AMD
rs-b300x8-pool-36cdu7      8        <none>
rs-mi325x8-pool-36cdum     <none>   8
(the remaining 4 CPU nodes are all <none>/<none>)
```

### A.2 Full-Cluster Pod Inventory (2026-11-22, nuc, `kubectl get pods -A -o wide`)

All 78 pods across 6 namespaces Running (`-o wide` minus the NOMINATED/READINESS columns; raw evidence for the 2.6 component inventory and the per-chapter verification tables). Points of interest: ① each DaemonSet class (cilium, csi-do-node, do-node-agent, telemetry, ssh-pubkey-installer, rclone-ds, Multus, ip-preserving-host-device-cni) runs 6 pods covering all nodes; ② the two GPU nodes carry the extra GPU/fabric components (device plugins, rdma-shared-dp, DCGM/AMD exporters); ③ rx-slurm1/2 have 6 pods each (controller 2/2, accounting, restapi, login, workers ×2), with worker placement matching 6.4/8.4; ④ the occasional RESTARTS (accounting, multus, hubble-relay) are 1-3 historical restarts — currently healthy (noted so the RESTARTS column isn't misread later).

```
NAMESPACE      NAME                                                READY   STATUS    RESTARTS      AGE     IP             NODE
cert-manager   cert-manager-55bb6b47cf-fjn56                       1/1     Running   0             21h     10.121.0.65    rs-cpu-pool-36cduc
cert-manager   cert-manager-cainjector-7c84589448-m6c2v            1/1     Running   0             21h     10.121.0.239   rs-cpu-pool-36cduu
cert-manager   cert-manager-webhook-7949787cd9-r4h6h               1/1     Running   0             21h     10.121.0.88    rs-cpu-pool-36cduc
kube-system    amd-gpu-device-plugin-fgd5g                         1/1     Running   0             30h     10.121.1.61    rs-mi325x8-pool-36cdum
kube-system    cilium-67dfv                                        2/2     Running   0             30h     10.120.0.15    rs-mi325x8-pool-36cdum
kube-system    cilium-kmg2m                                        2/2     Running   0             27h     10.120.0.5     rs-power-cpu-pool-3677pg
kube-system    cilium-lvv6m                                        2/2     Running   0             30h     10.120.0.13    rs-cpu-pool-36cduc
kube-system    cilium-pnmcg                                        2/2     Running   0             30h     10.120.0.14    rs-b300x8-pool-36cdu7
kube-system    cilium-tmp5x                                        2/2     Running   0             27h     10.120.0.3     rs-power-cpu-pool-3677pw
kube-system    cilium-v9gfn                                        2/2     Running   0             30h     10.120.0.10    rs-cpu-pool-36cduu
kube-system    coredns-869c9f5ffb-89qd6                            1/1     Running   0             30h     10.121.0.9     rs-cpu-pool-36cduc
kube-system    coredns-869c9f5ffb-rschz                            1/1     Running   0             30h     10.121.0.194   rs-cpu-pool-36cduu
kube-system    csi-do-node-9p9r9                                   2/2     Running   0             30h     10.120.0.10    rs-cpu-pool-36cduu
kube-system    csi-do-node-d8kjg                                   2/2     Running   0             27h     10.120.0.3     rs-power-cpu-pool-3677pw
kube-system    csi-do-node-jbzkq                                   2/2     Running   0             30h     10.120.0.13    rs-cpu-pool-36cduc
kube-system    csi-do-node-m4db7                                   2/2     Running   0             30h     10.120.0.15    rs-mi325x8-pool-36cdum
kube-system    csi-do-node-mf994                                   2/2     Running   0             30h     10.120.0.14    rs-b300x8-pool-36cdu7
kube-system    csi-do-node-mwbfs                                   2/2     Running   0             27h     10.120.0.5     rs-power-cpu-pool-3677pg
kube-system    do-node-agent-2jzpg                                 1/1     Running   0             27h     10.120.0.3     rs-power-cpu-pool-3677pw
kube-system    do-node-agent-2k97x                                 1/1     Running   0             27h     10.120.0.5     rs-power-cpu-pool-3677pg
kube-system    do-node-agent-amd-device-metrics-exporter-kntxw     3/3     Running   0             30h     10.120.0.15    rs-mi325x8-pool-36cdum
kube-system    do-node-agent-nvidia-dcgm-exporter-9w4rg            3/3     Running   0             30h     10.120.0.14    rs-b300x8-pool-36cdu7
kube-system    do-node-agent-x4v7f                                 1/1     Running   0             30h     10.120.0.13    rs-cpu-pool-36cduc
kube-system    do-node-agent-xxdlq                                 1/1     Running   0             30h     10.120.0.10    rs-cpu-pool-36cduu
kube-system    doks-telemetry-config-reloader-4cg88                1/1     Running   0             27h     10.120.0.3     rs-power-cpu-pool-3677pw
kube-system    doks-telemetry-config-reloader-dj8vg                1/1     Running   0             27h     10.120.0.5     rs-power-cpu-pool-3677pg
kube-system    doks-telemetry-config-reloader-hlqbr                1/1     Running   0             30h     10.120.0.15    rs-mi325x8-pool-36cdum
kube-system    doks-telemetry-config-reloader-wvlpg                1/1     Running   0             30h     10.120.0.14    rs-b300x8-pool-36cdu7
kube-system    doks-telemetry-config-reloader-xg2jc                1/1     Running   0             30h     10.120.0.13    rs-cpu-pool-36cduc
kube-system    doks-telemetry-config-reloader-zn9tc                1/1     Running   0             30h     10.120.0.10    rs-cpu-pool-36cduu
kube-system    hubble-relay-7448f89675-gcqwn                       1/1     Running   1 (30h ago)   30h     10.121.0.52    rs-cpu-pool-36cduc
kube-system    hubble-ui-5bb8b9bd74-vbwqw                          2/2     Running   0             30h     10.121.0.116   rs-cpu-pool-36cduc
kube-system    ip-preserving-host-device-cni-5q6rf                 1/1     Running   0             23h     10.120.0.3     rs-power-cpu-pool-3677pw
kube-system    ip-preserving-host-device-cni-8zp8z                 1/1     Running   0             23h     10.120.0.13    rs-cpu-pool-36cduc
kube-system    ip-preserving-host-device-cni-929ng                 1/1     Running   0             23h     10.120.0.15    rs-mi325x8-pool-36cdum
kube-system    ip-preserving-host-device-cni-scx99                 1/1     Running   0             23h     10.120.0.10    rs-cpu-pool-36cduu
kube-system    ip-preserving-host-device-cni-wdl2p                 1/1     Running   0             23h     10.120.0.5     rs-power-cpu-pool-3677pg
kube-system    ip-preserving-host-device-cni-xjxpp                 1/1     Running   0             23h     10.120.0.14    rs-b300x8-pool-36cdu7
kube-system    k8s-nvidia-device-plugin-r55s8                      1/1     Running   0             30h     10.121.1.223   rs-b300x8-pool-36cdu7
kube-system    konnectivity-agent-b97cfc7c-k4l5v                   1/1     Running   0             30h     10.121.0.114   rs-cpu-pool-36cduc
kube-system    konnectivity-agent-b97cfc7c-zh7vm                   1/1     Running   0             30h     10.121.0.5     rs-cpu-pool-36cduc
kube-system    kube-multus-ds-6xgv4                                1/1     Running   0             23h     10.120.0.3     rs-power-cpu-pool-3677pw
kube-system    kube-multus-ds-7wkgd                                1/1     Running   0             23h     10.120.0.5     rs-power-cpu-pool-3677pg
kube-system    kube-multus-ds-gvrcm                                1/1     Running   3 (22h ago)   23h     10.120.0.10    rs-cpu-pool-36cduu
kube-system    kube-multus-ds-j8lcg                                1/1     Running   0             23h     10.120.0.15    rs-mi325x8-pool-36cdum
kube-system    kube-multus-ds-pzxwh                                1/1     Running   0             23h     10.120.0.13    rs-cpu-pool-36cduc
kube-system    kube-multus-ds-z9glf                                1/1     Running   0             23h     10.120.0.14    rs-b300x8-pool-36cdu7
kube-system    rclone-ds-2db75                                     1/1     Running   0             18h     10.121.2.74    rs-power-cpu-pool-3677pg
kube-system    rclone-ds-6df6p                                     1/1     Running   0             18h     10.121.2.169   rs-power-cpu-pool-3677pw
kube-system    rclone-ds-cb7p2                                     1/1     Running   0             18h     10.121.0.13    rs-cpu-pool-36cduc
kube-system    rclone-ds-jsh9n                                     1/1     Running   0             18h     10.121.1.203   rs-b300x8-pool-36cdu7
kube-system    rclone-ds-lrzqv                                     1/1     Running   0             18h     10.121.0.180   rs-cpu-pool-36cduu
kube-system    rclone-ds-shv25                                     1/1     Running   0             18h     10.121.1.114   rs-mi325x8-pool-36cdum
kube-system    rdma-shared-dp-ds-b95db                             1/1     Running   0             30h     10.120.0.14    rs-b300x8-pool-36cdu7
kube-system    rdma-shared-dp-ds-mff5r                             1/1     Running   0             30h     10.120.0.15    rs-mi325x8-pool-36cdum
kube-system    ssh-pubkey-installer-5plmd                          1/1     Running   0             27h     10.120.0.3     rs-power-cpu-pool-3677pw
kube-system    ssh-pubkey-installer-5slgp                          1/1     Running   0             30h     10.120.0.13    rs-cpu-pool-36cduc
kube-system    ssh-pubkey-installer-clffj                          1/1     Running   0             27h     10.120.0.5     rs-power-cpu-pool-3677pg
kube-system    ssh-pubkey-installer-nfj99                          1/1     Running   0             30h     10.120.0.10    rs-cpu-pool-36cduu
kube-system    ssh-pubkey-installer-tcmx2                          1/1     Running   0             30h     10.120.0.15    rs-mi325x8-pool-36cdum
kube-system    ssh-pubkey-installer-xcj8c                          1/1     Running   0             30h     10.120.0.14    rs-b300x8-pool-36cdu7
mariadb        mariadb-0                                           1/1     Running   0             22h     10.121.0.151   rs-cpu-pool-36cduu
mariadb        mariadb-operator-6787d74f57-mpmk5                   1/1     Running   0             22h     10.121.0.143   rs-cpu-pool-36cduu
mariadb        mariadb-operator-cert-controller-78847f566f-tw6pv   1/1     Running   0             22h     10.121.0.186   rs-cpu-pool-36cduu
mariadb        mariadb-operator-webhook-d54dcd89f-jgnpt            1/1     Running   0             22h     10.121.0.238   rs-cpu-pool-36cduu
rx-slurm1      rx-slurm1-accounting-0                              1/1     Running   2 (79m ago)   18h     10.121.0.147   rs-cpu-pool-36cduu
rx-slurm1      rx-slurm1-controller-0                              2/2     Running   0             18h     10.121.0.101   rs-cpu-pool-36cduc
rx-slurm1      rx-slurm1-login-rx-slurm1-8668cf475c-tdlls          1/1     Running   0             18h     10.121.0.174   rs-cpu-pool-36cduu
rx-slurm1      rx-slurm1-restapi-67775c9795-d9b7w                  1/1     Running   0             18h     10.121.0.27    rs-cpu-pool-36cduc
rx-slurm1      rx-slurm1-worker-cpu-0                              2/2     Running   0             18h     10.121.2.167   rs-power-cpu-pool-3677pw
rx-slurm1      rx-slurm1-worker-cpu-1                              2/2     Running   0             18h     10.121.2.25    rs-power-cpu-pool-3677pg
rx-slurm2      rx-slurm2-accounting-0                              1/1     Running   1 (19m ago)   4h7m    10.121.0.153   rs-cpu-pool-36cduu
rx-slurm2      rx-slurm2-controller-0                              2/2     Running   0             4h7m    10.121.0.139   rs-cpu-pool-36cduu
rx-slurm2      rx-slurm2-login-rx-slurm2-794dcd7b96-trskl          1/1     Running   0             4h7m    10.121.0.3     rs-cpu-pool-36cduc
rx-slurm2      rx-slurm2-restapi-7949f87bfd-x7b98                  1/1     Running   0             4h7m    10.121.0.134   rs-cpu-pool-36cduu
rx-slurm2      rx-slurm2-worker-b300-0                             2/2     Running   0             3h43m   10.121.1.254   rs-b300x8-pool-36cdu7
rx-slurm2      rx-slurm2-worker-mi325-0                            2/2     Running   0             3h43m   10.121.1.7     rs-mi325x8-pool-36cdum
slinky         slurm-operator-5f4db484b4-mn2vc                     1/1     Running   0             21h     10.121.0.209   rs-cpu-pool-36cduu
slinky         slurm-operator-webhook-d9897fcc8-n5zkh              1/1     Running   0             21h     10.121.0.85    rs-cpu-pool-36cduc
```

### A.3 rx-slurm1's Slurm View and Job History (2026-11-22, inside login)

The live state of the partitioned-ownership mode — note that `sinfo`'s `%c` shows **CPUTot=8** (host cores) while the **schedulable `CPUEfctv=4`** (the pod's 4-core limit) is only visible via `scontrol`; this matches the 6.4 verification table:

```
$ sinfo -N -o "%N %P %a %c %m %G %t"
NODELIST PARTITION AVAIL CPUS MEMORY GRES STATE
cpu-0 all* up 8 15998 (null) idle
cpu-0 cpu up 8 15998 (null) idle
cpu-1 all* up 8 15998 (null) idle
cpu-1 cpu up 8 15998 (null) idle

$ scontrol show node cpu-0 | grep -E "CPUTot|CPUAlloc|CPUEfctv|RealMemory"
   CPUAlloc=0 CPUEfctv=4 CPUTot=8 CPULoad=0.11
   RealMemory=15998 AllocMem=0 FreeMem=6451 Sockets=1 Boards=1
```

Accounting for all jobs (`sacct -X`; jobs 5/11 are the failure records of 7.4 pitfalls ①②; jobs 7/12/9 are the three allReduce experiments):

```
$ sacct -X -n --starttime 2026-11-21 --format JobID,JobName%20,Partition,State,Elapsed,End
1    hostname  all COMPLETED 00:00:00 2026-11-22T05:27:49
2     python3  all COMPLETED 00:00:02 2026-11-22T05:27:51
3         cat  all COMPLETED 00:00:00 2026-11-22T05:27:59
4    hostname  all COMPLETED 00:00:00 2026-11-22T05:34:15
5      ar-1g   cpu     FAILED 00:00:04 2026-11-22T05:41:51
6         ls   all COMPLETED 00:00:00 2026-11-22T05:42:16
7      ar-1g   cpu  COMPLETED 00:00:40 2026-11-22T05:42:56
8         ls   all COMPLETED 00:00:00 2026-11-22T05:45:14
9     mpi-ar   cpu  COMPLETED 00:00:47 2026-11-22T05:46:01
10        ls   all COMPLETED 00:00:00 2026-11-22T05:48:45
11   ar-srun   cpu     FAILED 00:00:01 2026-11-22T05:48:46
12   ar-srun   cpu  COMPLETED 00:00:36 2026-11-22T05:49:39
```

### A.4 rx-slurm2's Slurm View (2026-11-22, inside login, `sinfo`)

The live state of the full-ownership mode (raw evidence for the "full CPU/MEM" row of the 8.4 verification table; `%c` is CPUTot, `%m` is RealMemory):

```
$ sinfo -N -o "%N %P %a %c %m %G %t"
NODELIST PARTITION AVAIL CPUS MEMORY GRES STATE
b300-0 b300 up 224 3612499 gpu:b300:8 idle
b300-0 all* up 224 3612499 gpu:b300:8 idle
mi325-0 mi325 up 160 1290086 gpu:mi325x:8 idle
mi325-0 all* up 160 1290086 gpu:mi325x:8 idle

$ sinfo -o "%P %a %l %D %N %G"
PARTITION AVAIL TIMELIMIT NODES NODELIST GRES
b300 up infinite 1 b300-0 gpu:b300:8
mi325 up infinite 1 mi325-0 gpu:mi325x:8
all* up infinite 1 mi325-0 gpu:mi325x:8
all* up infinite 1 b300-0 gpu:b300:8
```

(The raw output of the multi-cluster registry `sacctmgr show cluster` is in A.5.)

### A.5 Multi-Cluster Registration in the Shared Accounting Database (sacctmgr, inside the rx-slurm2 login)

`sacctmgr show cluster` — both clusters coexisting in the same MariaDB (3.2's shared design; raw evidence for the "accounting" row of the 8.4 verification table). Even from rx-slurm2's login, rx-slurm1's registry row is visible (3.3: `sacctmgr show cluster` queries the shared registry — any live cluster can act as the "front desk"):

```
root@rx-slurm2-login-rx-slurm2-794dcd7b96-trskl:~# sacctmgr show cluster
   Cluster     ControlHost  ControlPort   RPC     Share GrpJobs       GrpTRES GrpSubmit MaxJobs       MaxTRES MaxSubmit     MaxWall                  QOS   Def QOS 
---------- --------------- ------------ ----- --------- ------- ------------- --------- ------- ------------- --------- ----------- -------------------- --------- 
 rx-slurm1    10.121.0.101         6817 11520         1                                                                                           normal           
 rx-slurm2    10.121.0.139         6817 11520         1                                                                                           normal           
```

### A.6 Device Inventory Inside the GPU Workers (2026-11-22, `kubectl exec ... -c slurmd`)

Raw evidence for the "GPUs / RDMA verbs / fabric NICs" rows of the 8.4 verification table — the container's view after the RDMA dual-layer handover:

```
# B300 worker (nvidia-smi -L -> 8 cards; ibv_devinfo -l -> 20 HCAs: 16 RoCE VFs + 4 IB ports)
$ kubectl -n rx-slurm2 exec rx-slurm2-worker-b300-0 -c slurmd -- sh -c 'nvidia-smi -L'
GPU 0: NVIDIA B300 SXM6 AC (UUID: GPU-d34a5386-e775-d319-244c-309dd9a9bf0e)
GPU 1: NVIDIA B300 SXM6 AC (UUID: GPU-e8791da6-8caf-cd8a-aa6f-10fe703639bb)
GPU 2: NVIDIA B300 SXM6 AC (UUID: GPU-0c1da998-cced-724f-d6c1-cc9fdcc9d959)
GPU 3: NVIDIA B300 SXM6 AC (UUID: GPU-4fc39624-d477-9a0e-3511-b34f97dd0f72)
GPU 4: NVIDIA B300 SXM6 AC (UUID: GPU-932f8126-0001-51c6-68b9-28229d1bdb25)
GPU 5: NVIDIA B300 SXM6 AC (UUID: GPU-792564f8-8552-4705-d51c-7ade749acdec)
GPU 6: NVIDIA B300 SXM6 AC (UUID: GPU-87c6d92d-4ce2-45f3-49f4-c2e8fd64eba9)
GPU 7: NVIDIA B300 SXM6 AC (UUID: GPU-1a7ad348-9ae4-e1ee-4157-6d9592048a15)

$ ... -- ibv_devinfo -l
20 HCAs found:
	mlx5_0 ... mlx5_19

# MI325X worker (/dev/infiniband: 8 uverbs/umad sets; ip link counts 8 fabric NICs —
# the 8 rail-only NICs passed through by Multus)
$ kubectl -n rx-slurm2 exec rx-slurm2-worker-mi325-0 -c slurmd -- ls /dev/infiniband
rdma_cm umad0-7 uverbs0-7
$ ... -- sh -c 'ip -br link | grep -c fabric'
8
```

### A.7 Helm Release Ledger and rx-slurm2 Revision History (2026-11-22, nuc)

`helm list -A` — each of the 6 releases in the cluster has its own ledger (the ledger mechanism of 3.1; the inventory command of 4.2):

```
NAME                    NAMESPACE       REVISION        UPDATED                                 STATUS          CHART                APP VERSION
cert-manager            cert-manager    1               2026-11-21 17:33:28.321965728 -0800 PST deployed        cert-manager-v1.21.3           v1.21.3    
mariadb-operator        mariadb         1               2026-11-21 17:19:01.125354413 -0800 PST deployed        mariadb-operator-26.10.2       26.10.2    
mariadb-operator-crds   mariadb         1               2026-11-21 17:18:59.163069348 -0800 PST deployed        mariadb-operator-crds-26.10.2  0.0.0      
rx-slurm1               rx-slurm1       1               2026-11-21 21:17:35.55496484 -0800 PST  deployed        slurm-1.2.4                26.05      
rx-slurm2               rx-slurm2       3               2026-11-22 11:36:06.792653429 -0800 PST deployed        slurm-1.2.4                26.05      
slurm-operator          slinky          1               2026-11-21 17:34:50.194706352 -0800 PST deployed        slurm-operator-1.2.4           1.2.4      
```

`helm history rx-slurm2 -n rx-slurm2` — one ledger's revision history; REVISION 3 is the trail of the two upgrade rounds (the two pitfalls of 8.4: the Multus annotation field and the NAD ns prefix — one upgrade per fix):

```
REVISION        UPDATED                         STATUS          CHART           APP VERSION     DESCRIPTION     
1               Sun Nov 22 11:12:08 2026        superseded      slurm-1.2.4     26.05           Install complete
2               Sun Nov 22 11:24:24 2026        superseded      slurm-1.2.4     26.05           Upgrade complete
3               Sun Nov 22 11:36:06 2026        deployed        slurm-1.2.4     26.05           Upgrade complete
```

[↑ Back to TOC](#top)

---
