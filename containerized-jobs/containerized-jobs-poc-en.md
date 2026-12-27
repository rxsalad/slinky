<a id="top"></a>

# Containerized Jobs POC: Pyxis + Enroot Experimental Validation

> *English version of [containerized-jobs-poc.md](containerized-jobs-poc.md).*
>
> Hands-on validation record for [containerized-jobs-concepts-en.md](containerized-jobs-concepts-en.md): concepts and solution design live in that document; this one covers only steps, commands, and measured results. Test scripts and YAML live in this directory (`README.md` has the full layout; subdirectories `access/`, `storage/`, `rdma/`, `mariadb/`, `test-pods/`, `rx-pyxis/`); **all commands in this document assume this directory as the working directory**; "inferred" / "not tested" means not verified on this cluster.
>
> **⚠️ POC only, not production-ready.** Unhardened surfaces: node SSH open to the internet, no NetworkPolicy, root jobs, inter-job GPU isolation relying solely on environment-variable filtering (bypassable by a process; no kernel-level device access control enabled), single-replica database/controller, single root user. Before production, work through the checklist in 9.4.
>
> The slurmd **privileged container is an architecture constraint hard-coded in the operator** (Slurm cgroup management + enroot mounts) — it cannot be turned off and need not be treated as a security defect: upstream [issue #238](https://github.com/SlinkyProject/slurm-operator/issues/238) has requested non-privileged support, not yet implemented (no config option in v1.2/v1.3). If privileged containers are unacceptable, evaluate `slurm-bridge` from the same Slinky project (workloads are ordinary K8S Pods, no nested privilege).
>
> **Lab environment**: the lab has only **2 × MI325X×8 (fabric) + 1 × MI350X×8 (fabric)**, no further GPU nodes available; **no NFS service** — a separate Droplet stands in for one (ch. 2). **The RDMA network and storage are lab-grade, not production-grade** — the fabric switched network, NFS server, and MariaDB have no high availability, redundancy, or performance tuning. Experiment scale, MI350X cross-node testing (impossible here), and multi-user validation are all limited by this.
>
> **Environment**: dedicated cluster `rs-slinky-poc` (sfo2, created 2026-12-26, ch. 1); the whole cluster is destroyed when the experiment ends.

## Contents

- **[0. Solution Summary](#poc0)**
- **[1. Prerequisites: cluster rs-slinky-poc](#poc1)**
  - [1.1 Cluster creation](#poc1-1) · [1.2 Cluster access](#poc1-2) · [1.3 GPU delivery](#poc1-3)
  - [1.4 Node networking & RDMA NICs](#poc1-4) · [1.5 Node SSH](#poc1-5) · [1.6 Node tooling: amd-smi](#poc1-6)
- **[2. Shared storage: NFS](#poc2)**
- **[3. RDMA NIC configuration](#poc3)**
  - [3.1 Multus](#poc3-1) · [3.2 rail mapping](#poc3-2) · [3.3 NAD](#poc3-3)
- **[4. Test server pods: full-stack access verification](#poc4)**
  - [4.1 Deployment](#poc4-1) · [4.2 Basic tests](#poc4-2) · [4.3 libionic fix](#poc4-3) · [4.4 Notes](#poc4-4)
- **[5. MariaDB](#poc5)**
- **[6. Deployment: pyxis NodeSets + partitions](#poc6)**
  - [6.1 Deployment plan](#poc6-1) · [6.2 Deployment steps](#poc6-2)
  - [6.2.1 operator](#poc6-2-1) · [6.2.2 prerequisites](#poc6-2-2) · [6.2.3 slurm chart](#poc6-2-3)
- **[7. pyxis container jobs: functionality, performance, isolation](#poc7)**
  - [7.1 Basic job](#poc7-1) · [7.2 Full-stack](#poc7-2) · [7.3 Entering the container](#poc7-3)
  - [7.4 Single-node AllReduce](#poc7-4) · [7.5 GPU isolation](#poc7-5) · [7.6 ENROOT_RESTRICT_DEV](#poc7-6)
- **[8. Cross-node 16-GPU AllReduce: GPU Direct RDMA](#poc8)**
- **[9. Conclusions](#poc9)**
  - [9.1 Overall conclusion](#poc9-1) · [9.2 Key numbers](#poc9-2) · [9.3 Findings](#poc9-3)
  - [9.4 Production checklist](#poc9-4) · [9.5 Not tested](#poc9-5) · [9.6 Environment disposal](#poc9-6)
- **[Appendix: full cluster inventory](#appendix)**

---

<a id="poc0"></a>

## 0. Solution Summary

**One sentence**: users submit an ordinary sbatch/srun job plus a single `--container-image` parameter, and the job runs inside that container; the container is an **ordinary child process** of slurmd — no daemon — so Slurm's scheduling, cgroups, and accounting apply to it in full, and GPU Direct RDMA performance carries no penalty.

**Who delivers each resource** (the key to understanding the whole solution):

| Resource | Delivered by | Mechanism | Chapter |
|------|--------|------|------|
| **GPU** | DOKS AMD device plugin | K8S resource `amd.com/gpu: 8` → `/dev/kfd` + `renderD128..184` handed into the worker pod | 1.3 |
| **RDMA verbs devices** | rdma-shared device plugin | K8S resource `rdma/fabric0-7: 100` → `/dev/infiniband/uverbs*` handed into the worker pod | 1.4 |
| **fabric NICs** | Multus + host-device CNI | pod annotation references a NAD → the whole NIC (netdev + fe80 address) is **moved** from the host into the worker pod's netns | 3.1-3.3 |
| **NFS shared storage** | kubelet native nfs volume or CSI plugin | PV/PVC → visible in the pod; inside the container `--container-mounts` is required. Native volumes (used in this POC) are simple with no extra component; CSI (e.g. `csi-driver-nfs`) adds dynamic provisioning/snapshots at the cost of one more layer | 2 |
| **Training container image** | pyxis + enroot | `--container-image` on sbatch/srun → pyxis calls enroot to pull from the registry and convert to squashfs → started as a slurmd child process | 6-8 |
| **Slurm cluster** | slurm-operator + slurm chart | CR → operator creates pods (controller/accounting/restapi/login/worker) | 6 |
| **Accounting** | mariadb-operator | MariaDB instance + `accounting.storageConfig` pointing at it | 5 |

**Two layers of sharing** (an enroot container swaps only the rootfs; everything else is inherited from the worker pod):

| What is shared | How | Why it can be shared |
|----------|----------|-------------|
| GPU/RDMA device files | the container inherits the worker pod's `/dev` view | enroot creates only a mount ns, no device ns |
| fabric NICs + eth0 | the container inherits the worker pod's netns | enroot creates no network ns |
| `/dev/shm` | the container inherits the worker pod's IPC ns | enroot creates no IPC ns |
| `/shared` (NFS) | explicit bind mount via `--container-mounts` | mount-ns isolation — the **only** resource that must be specified explicitly |

**Performance baseline**: MI350X single-node 8-GPU AllReduce **367 GiB/s**, MI325X two-node 16-GPU **337 GiB/s (GPU Direct RDMA over fabric)** — the container is not a performance boundary.

---

<a id="poc1"></a>

## 1. Prerequisites: cluster rs-slinky-poc

<a id="poc1-1"></a>

### 1.1 Cluster creation

Creation command (2026-12-26, took 12m31s, ID `65d3ecc4-...-c1d0e8bb1c21`):

``` bash
doctl kubernetes cluster create rs-slinky-poc \
  --region sfo2 \
  --version 1.37.2-do.4 \
  --node-pool "name=rs-cpu-pool;size=s-4vcpu-16gb-320gb-intel;count=2" \
  --node-pool "name=rs-mi325x8-pool;size=gpu-mi325x8-2048gb-fabric-contracted;count=2" \
  --node-pool "name=rs-mi350x8-pool;size=gpu-mi350x8-2304gb-fabric-contracted;count=1" \
  --tag "rs-test"
```

| Pool | Nodes | Purpose |
|----|------|------|
| rs-cpu-pool | 2 × s-4vcpu-16gb | Management plane |
| rs-mi325x8-pool | 2 × MI325X×8 fabric | **Two same-model nodes** — enables the cross-node RDMA comparison |
| rs-mi350x8-pool | 1 × MI350X×8 fabric | NIC vendor differs from the 325 (1.4); device layout identical to the 325 (3.2) |

**K8S `1.37.2-do.4`** ✅: this POC deploys **Slinky (Slurm on Kubernetes)** via two companion charts — `slurm-operator` (operator + CRDs) and `slurm` (values rendered into a CR), **both 1.2.4**. The upstream matrix declares 1.2.X supports K8S 1.35–1.37; **first-time validation passed at both the install level and the CR-instance level** (6.2.1/6.2.3).

Nodes: Debian 13, kernel `6.12.122+deb13-amd64`; GPU node labels `gpu-brand=amd`, `gpu-model=mi325x|mi350x`, `amd.com/gpu=8` (label), taint `amd.com/gpu:NoSchedule`. All 5 nodes Ready.

<a id="poc1-2"></a>

### 1.2 Cluster access

A dedicated kubeconfig, leaving the global config untouched:

``` bash
doctl kubernetes cluster kubeconfig show rs-slinky-poc > ~/.kube/rs-slinky-poc.yaml
export KUBECONFIG=~/.kube/rs-slinky-poc.yaml     # not persisted across sessions
```

⚠️ Measured: recent `doctl create/update` versions **automatically** merge credentials into `~/.kube/config` and switch the global context.

<a id="poc1-3"></a>

### 1.3 GPU delivery: enabling the AMD device plugin

Starting with DOKS 1.37, GPU delivery is an optional plugin: not installed by default — `amd.com/gpu` shows `<none>`. Choose one of two **mutually exclusive** options: `amd_gpu_device_plugin` (extended resources) or `amd_gpu_dra_driver` (DRA). We chose the **device plugin**: the Slinky values use `amd.com/gpu: 8` extended-resource semantics (DRA needs ResourceClaim, unsupported by chart 1.2.4 — inferred).

``` bash
doctl kubernetes cluster update rs-slinky-poc --enable-amd-gpu-device-plugin
# within tens of seconds all three GPU nodes show allocatable amd.com/gpu=8 (measured)
```

<a id="poc1-4"></a>

### 1.4 Node networking and RDMA NIC inventory

**DOKS worker node (host) network interfaces** (as seen when SSH'd onto the node; layout identical on both node types):

| Interface | Network | IP | MTU | Purpose |
|------|------|-----|-----|------|
| **eth0** | Public internet | `64.227.53.18/20` ([changes on every rebuild]) | 1500 | SSH management, apt/docker pulls |
| **eth1** | VPC internal | `10.120.0.12/20` | 1500 | Inter-node VPC traffic: NFS (`10.120.0.4`), Cilium overlay underlay |
| **fabric0-7** | RDMA rail | No IPv4, `fe80::` only | **4200** | 400G GPU Direct RDMA — moved into the worker pod by Multus, not resident on the host |

**RDMA NIC comparison across the two node types:**

| | MI325X ×2 | MI350X |
|---|---|---|
| NIC/driver | **Mellanox mlx5** | **ionic driver** (AMD Pensando) |
| Kernel RDMA devices | uverbs0-7, `/sys/class/infiniband/mlx5_0-7` healthy | uverbs0-7, `/sys/class/infiniband/ionic_0-7` healthy |
| Userspace verbs | `libmlx5` ships with the standard packages — works out of the box | **container layer needs `libionic1` added** (see 4.3) — host kernel devices intact |

**RDMA device delivery**: DOKS **pre-installs** the rdma-shared device plugin on fabric nodes (appendix daemonset `rdma-shared-dp-ds`, node selector `is-gpu-fabric-connected=true`), delivering the node's uverbs devices to pods as the K8S extended resource `rdma/fabric0-7: 100` — the same mechanism as the GPU device plugin in 1.3. The fabric **NICs** do not go through a device plugin; Multus moves the whole card in (ch. 3).

<a id="poc1-5"></a>

### 1.5 Node SSH access

The deployer's public key is injected into root `authorized_keys` on every node (a resident DaemonSet; measured 5/5 `pubkey installed`):

``` bash
kubectl -n kube-system create configmap ssh-authorized-keys --from-file=authorized_keys=$HOME/.ssh/pk.pub   # the DaemonSet reads this copy
kubectl create configmap ssh-authorized-keys --from-file=authorized_keys=$HOME/.ssh/pk.pub                 # spare copy in default ns (optional)
kubectl apply -f access/ssh-key-installer.yaml
```

Node public IPs ([change on every rebuild]; re-check with `doctl compute droplet list`):

| Node | Public IP | SSH verified |
|------|---------|----------|
| rs-mi325x8-pool-3l0ym0 | 64.227.53.18 | ✓ `/dev/kfd` + cards all present |
| rs-mi325x8-pool-3l0ym1 | 165.227.31.80 | Same pool, same model |
| rs-mi350x8-pool-3l0ymz | 167.172.115.122 | ✓ 64 `renderD` devices (see 3.2) |
| rs-cpu-pool-3l0ymd/mv | 64.227.91.105 / 64.225.116.97 | — |

<a id="poc1-6"></a>

### 1.6 Node tooling: installing amd-smi

**Why a manual install is needed**: the DOKS `gpu-amd` node image omits amd-smi to stay lean. Note: **`rocm/pytorch` and similar container images ship amd-smi** — it works out of the box inside job containers; what this section installs is the **node-side** copy (for SSH troubleshooting).

Completed on the 3 GPU nodes on 2026-12-26 (dependencies are only the kernel driver + bundled libraries, **no ROCm userspace dependency**; lost on node rebuild):

``` bash
NODE=<GPU node public IP>
ssh root@$NODE 'cd /tmp && \
  curl -sO https://repo.radeon.com/rocm/apt/7.2.2/pool/main/r/rocm-core/rocm-core_7.2.2.70202-86~24.04_amd64.deb && \
  curl -sO https://repo.radeon.com/rocm/apt/7.2.2/pool/main/a/amd-smi-lib/amd-smi-lib_26.2.2.70202-86~24.04_amd64.deb'
ssh root@$NODE 'dpkg -i /tmp/rocm-core_*.deb && dpkg -i /tmp/amd-smi-lib_*.deb; apt --fix-broken install -y'
ssh root@$NODE 'apt-get install -y libdrm-amdgpu1'    # without it BDF silently becomes 0000:00:00.0
ssh root@$NODE 'ln -sf /opt/rocm/bin/amd-smi /usr/local/bin/amd-smi && rm -f /tmp/*.deb'
```

Measured (identical on all 3 nodes): `AMDSMI Tool: 26.2.2 | amdgpu version: 6.19.14.31400000`; 8 GPUs per node, BDFs `0000:83..bb` normal, **MI350X also enumerates 8 GPUs normally**.

> **`ROCm version: 7.2.2` ≠ ROCm installed**: that line reads `/opt/rocm/.info/version`, written by the `rocm-core` metadata package — a bookkeeping string; measured on the node, there are **0** ROCm compute libraries — the compute stack can only come from the container image.

[↑ Back to TOC](#top)

---

<a id="poc2"></a>

## 2. Shared storage: NFS rs-sfo2-store

**Background**: the POC environment (sfo2) has no usable NFS service, while shared storage is a necessity for a Slurm cluster (`/shared` for login/worker). A separate droplet `rs-sfo2-store` was therefore created as the NFS server, in the same VPC as the cluster. This droplet is **independent of the K8S cluster** — it keeps running after the cluster is destroyed.

**Onboarding (completed and verified 2026-12-26)**: native nfs volumes (no CSI driver), a three-file YAML set:

| File | Contents | Measured |
|------|------|------|
| `storage/nfs-common-installer.yaml` | DaemonSet auto-installs `nfs-common` | 5/5 installed |
| `storage/nfs-store-pv.yaml` | PV `nfs-store` (280Gi / RWX / Retain) + PVC (default ns) | Both **Bound** |
| `storage/nfs-test.yaml` | Verification pods (one CPU + one GPU) | All 3 pods Ready |

``` bash
kubectl apply -f storage/nfs-common-installer.yaml
kubectl apply -f storage/nfs-store-pv.yaml
kubectl apply -f storage/nfs-test.yaml            # delete after use
```

Verification (measured, all passing): **all three node types mounted successfully**; writes instantly visible; exec bit works; mount options checked (`nfs4 vers=4.1, hard, tcp, timeo=150`).

Note: the PVC belongs to the default ns — the Slurm cluster (its own ns) needs **its own PV/PVC pair** (one PV binds exactly one PVC).

[↑ Back to TOC](#top)

---

<a id="poc3"></a>

## 3. RDMA NIC configuration

This chapter's goal: the configuration chain for passing fabric NICs through into pods (Multus → NAD), plus handling of the differences between the two NIC types.

<a id="poc3-1"></a>

### 3.1 Multus installation (✅)

The CNI meta-plugin — a prerequisite for pods to reference NADs via annotations (without the Multus CRDs the annotation **fails silently**):

``` bash
kubectl apply -f https://raw.githubusercontent.com/k8snetworkplumbingwg/multus-cni/master/deployments/multus-daemonset-thick.yml
```

Measured: **5/5 Running**; CRDs created; `clusterNetwork` points at Cilium — the overlay does not disturb existing networking. Must be re-applied on cluster rebuild.

<a id="poc3-2"></a>

### 3.2 NIC inventory and rail mapping (✅)

**Rail mapping: the layout is identical on both node types, `GPU_i ↔ fabric_i` one-to-one**:

| GPU | BDF | Rail NIC | NIC PCI | NUMA |
|---|---|---|---|---|
| GPU 0 | 0000:83:00.0 | fabric0 | 0000:84:00.0 | 0 |
| GPU 1 | 0000:8b:00.0 | fabric1 | 0000:8c:00.0 | 0 |
| GPU 2 | 0000:93:00.0 | fabric2 | 0000:94:00.0 | 0 |
| GPU 3 | 0000:9b:00.0 | fabric3 | 0000:9c:00.0 | 0 |
| GPU 4 | 0000:a3:00.0 | fabric4 | 0000:a4:00.0 | 1 |
| GPU 5 | 0000:ab:00.0 | fabric5 | 0000:ac:00.0 | 1 |
| GPU 6 | 0000:b3:00.0 | fabric6 | 0000:b4:00.0 | 1 |
| GPU 7 | 0000:bb:00.0 | fabric7 | 0000:bc:00.0 | 1 |

**renderD node inventory (the answer to "64 vs 8")**: every host has **64 renderD devices** — each GPU exposes 8: **1 primary node** (renderD128/136/.../184, stride 8) + 7 `amdgpu_xcp_N` partition nodes. A pod sees only 8 = **the device plugin delivers only the primary nodes**. **The `File=` lines in gres.conf list the 8 primary node paths**.

<a id="poc3-3"></a>

### 3.3 NAD creation (✅)

8 NADs, default ns, `host-device` plugin (moves the host fabric port entirely into the pod's network stack):

``` bash
kubectl apply -f rdma/network-attachments.yaml
kubectl get network-attachment-definitions.k8s.cni.cncf.io     # → roce-net-fabric0~7
```

Measured: inside the pod **fabric0-7 all present, UP, MTU 4200**; while the pod runs, the host has 0 fabric ports; they are returned when the pod is deleted.

Note: **the Slurm cluster's pods live in their own ns** — annotations must carry the `default/` prefix.

[↑ Back to TOC](#top)

---

<a id="poc4"></a>

## 4. Test server pods: full-stack access verification

Run a test server pod on each GPU node type and verify that all four elements — **GPU compute, RDMA devices, fabric NICs, NFS** — are accessible inside the pod: the end-to-end acceptance of ch. 3.

<a id="poc4-1"></a>

### 4.1 Deployment structure and result

`test-pods/mi325x8-server.yaml` / `mi350x8-server.yaml`:

| Item | mi325x8-server | mi350x8-server |
|----|----------------|----------------|
| Replicas | **2** (auto-spread one per node at full occupancy) | **1** |
| Image | `rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0` | Same |
| Startup script | Install RDMA/network tools → sleep | Same **+ `libionic1`** (4.3) → sleep |
| GPU/RDMA | `amd.com/gpu: 8` + `rdma/fabric0-7: 100` | Same |
| Volumes | `/workspace/nfs` + HF cache + `/dev/shm` 64G | Same |

Deployment result: all 3 pods Running, exactly one per GPU node. **Deleted after verification**; the yamls are kept for rebuilding.

<a id="poc4-2"></a>

### 4.2 Basic tests (✅ all passed)

| Check | MI325X ×2 | MI350X |
|------|-----------|--------|
| **GPU compute** (512² matmul per GPU) | **8/8 OK**, cap (9,4) | **8/8 OK**, cap **(9,5)=gfx950** |
| **verbs HCAs** | **8 (mlx5_0-7)** | **8 (ionic_0-7)** — after installing `libionic1`, Active 400 Gb/s |
| **fabric NICs** | 8 ports UP, MTU 4200 | Same |
| **Cross-node connectivity** | Rail-to-rail all reachable (RTT 0.09-0.12 ms) | Same |
| **NFS / shm** | ✓ / ✓ | Same |

**Conclusion: on both GPU node types, all four elements are accessible inside the pod**, and a pod rebuild automatically restores the full chain (measured in 4.3).

<a id="poc4-3"></a>

### 4.3 MI350X: the libionic provider fix

**Symptom**: on MI350X, `ibv_devinfo -l` reports **0 HCAs** — yet the uverbs device files are all present and fabric ping passes everywhere.

**Root cause**: RDMA verbs come in kernel/userspace **pairs** — the kernel side was fine, but the standard Ubuntu `ibverbs-providers` package **has no ionic provider**.

**Fix** (AMD's official `amdainic` repo; pick the version matching the driver/firmware):

``` bash
ETHTOOL_FW=$(ethtool -i fabric0 | awk '/firmware-version/{print $2}')   # measured on this node: 1.117.5-a-196
mkdir -p /etc/apt/keyrings
[ -f /etc/apt/keyrings/rocm.gpg ] || curl -fsSL https://repo.radeon.com/rocm/rocm.gpg.key | gpg --dearmor -o /etc/apt/keyrings/rocm.gpg
echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/rocm.gpg] https://repo.radeon.com/amdainic/pensando/ubuntu/${ETHTOOL_FW} noble main" > /etc/apt/sources.list.d/ainic.list
apt-get update -qq && apt-get install -y -qq libionic1
```

Result: `ibv_devinfo -l` → **8 HCAs (ionic_0-7)**; `ibstat ionic_0` → **Active, 400 Gb/s**. MI325X does not need this step.

**Input to ch. 6**: on the production path, pyxis bakes libionic into the **training image layer**. ⚠️ The symptom of a missing install is not an error — NCCL/RCCL **silently falls back to TCP**.

<a id="poc4-4"></a>

### 4.4 Operational notes

1. **ReplicaSet template changes do not roll existing pods** — "apply → delete pod" is a two-step sequence.
2. **No readinessProbe**: "Ready" ≠ "tools ready" — probe with `command -v ibv_devinfo`.
3. iputils ping prints `rtt min/avg/max/mdev`; don't parse script output against an "X avg" style value.

[↑ Back to TOC](#top)

---

<a id="poc5"></a>

## 5. MariaDB (Slurm accounting database)

**Deployment (completed 2026-12-27).** The database tier lives in the `mariadb` ns. Single-instance MariaDB 11.8 (measured **11.8.10**), data on 10Gi block storage (Retain). Names/database/user/Secret match the slurm chart defaults.

``` bash
helm repo add mariadb-operator https://helm.mariadb.com/mariadb-operator && helm repo update mariadb-operator
helm install mariadb-operator-crds mariadb-operator/mariadb-operator-crds --version 26.10.2 --namespace mariadb --create-namespace
helm install mariadb-operator mariadb-operator/mariadb-operator --version 26.10.2 --namespace mariadb
kubectl -n mariadb rollout status deploy --timeout=180s
kubectl apply -f mariadb/mariadb.yaml
kubectl -n mariadb wait --for=condition=Ready pod/mariadb-0 --timeout=300s   # ⚠️ right after CR creation the pod doesn't exist yet — confirm the pod is created first
```

| Check | Result |
|------|------|
| operator | 3 pods Running (bundled certificate chain) |
| `MariaDB` CR | **READY=True** |
| Client test | slurm user login ✓, create/insert/select/drop table ✓ |
| myCnf | buffer_pool=256M ✓ |

Note: single instance, no backup, no HA. **Two prerequisites for ch. 6**: the password Secret is **copied (recreated)** into the cluster ns; the host is the FQDN `mariadb.mariadb.svc`.

[↑ Back to TOC](#top)

---

<a id="poc6"></a>

## 6. Deployment: pyxis NodeSets + partitions

**Decision**: topology = **two NodeSets: `mi325x8` ×2 + `mi350x8` ×1** (names encode the GPU count). Image strategy: **use upstream `slurmd-pyxis` / `login-pyxis` as-is**.

<a id="poc6-1"></a>

### 6.1 Deployment plan

| Item | Plan |
|----|------|
| Cluster naming | release = clusterName = ns = `rx-pyxis` |
| NodeSets | `mi325x8` ×2 + `mi350x8` ×1; same-named partitions + a default `all` |
| Images | Upstream `slurmd-pyxis:26.05-ubuntu26.04` / `login-pyxis` |
| login | `privileged: true` + SSH overlay (LB source-restricted) |
| gres.conf | `NodeName=<set>-[0-9] Type=<type> File=renderD128..184` × 2 lines |
| Accounting | Ch. 5 MariaDB (FQDN + Secret copy) |
| Shared storage | PV/PVC `nfs-store-rx-pyxis` (same server, different name) |
| RDMA | Full `rdma/fabric0-7: 100` + Multus annotations (**with the `default/` prefix**) |
| Training container image | `rocm/pytorch:rocm10.2.0` + libionic layer |

<a id="poc6-2"></a>

### 6.2 Deployment steps

<a id="poc6-2-1"></a>

#### 6.2.1 cert-manager + slurm-operator (first-time validation on K8S 1.37 passed)

``` bash
kubectl create namespace slinky
helm install cert-manager oci://quay.io/jetstack/charts/cert-manager \
  --namespace cert-manager --create-namespace --set crds.enabled=true
kubectl -n cert-manager rollout status deploy --timeout=180s
helm install slurm-operator oci://ghcr.io/slinkyproject/charts/slurm-operator \
  --version 1.2.4 --set crds.enabled=true --namespace slinky
kubectl -n slinky rollout status deploy --timeout=180s
```

| Check | Result |
|------|------|
| cert-manager | v1.22.0, 3 pods Running |
| slurm-operator | 1.2.4, 2 pods Running |
| CRDs | slinky 6 + cert-manager 6 |
| Webhook certificate chain | All READY=True |
| Operator logs | All four controller groups started normally |

<a id="poc6-2-2"></a>

#### 6.2.2 rx-pyxis prerequisites

``` bash
kubectl create namespace rx-pyxis
kubectl -n rx-pyxis create secret generic mariadb-password \
  --from-literal=password="$(kubectl -n mariadb get secret mariadb-password -o jsonpath='{.data.password}' | base64 -d)"
kubectl -n rx-pyxis create configmap slurm-ssh-keys --from-file=authorized_keys=$HOME/.ssh/pk.pub
kubectl apply -f rx-pyxis/nfs-store-rx-pyxis.yaml
```

Measured: ns, Secret + CM, PV/PVC both **Bound**.

<a id="poc6-2-3"></a>

#### 6.2.3 slurm chart + pyxis NodeSets (deployment-level acceptance all passed)

``` bash
helm install rx-pyxis oci://ghcr.io/slinkyproject/charts/slurm --version 1.2.4 \
  --namespace rx-pyxis \
  -f rx-pyxis/slurm-values.yaml -f rx-pyxis/slurm-values-ssh.yaml
```

**Acceptance (2026-12-27, all measured and passing)** — all 7 pods Running:

| Acceptance item | Result |
|--------|------|
| Pod placement | 3 workers, exactly one per GPU node |
| Resource accounting | Per node GPU 8/8 and rdma 100/100, fully allocated to the worker |
| Inside the worker | `/dev/kfd` ✓, 8 uverbs ✓, 8 fabric ports UP, `/dev/shm` 64G, `/shared` NFS ✓ |
| **NICs removed from the host** | All three hosts show 0 fabric netdevs |
| Slurm | `sacctmgr` registered rx-pyxis; `srun -N3 hostname` COMPLETED on all three nodes |
| Gres view | `gpu:mi325x:8` ×2 + `gpu:mi350x:8` ×1, all idle |

``` text
$ kubectl -n rx-pyxis get pods -o wide
rx-pyxis-slurm-controller-0    2/2  Running  rs-cpu-pool-3l0ymd
rx-pyxis-slurm-accounting-0    1/1  Running  rs-cpu-pool-3l0ymv
rx-pyxis-slurm-worker-mi325x8-0  2/2  Running  rs-mi325x8-pool-3l0ym1
rx-pyxis-slurm-worker-mi325x8-1  2/2  Running  rs-mi325x8-pool-3l0ym0
rx-pyxis-slurm-worker-mi350x8-0  2/2  Running  rs-mi350x8-pool-3l0ymz
(+ 1 restapi and 1 login each)

$ sinfo -o "%N %.10P %.5a %.5c %.9m %.14G %.5t"
mi325x8-[0-1]  mi325x8  up  160  1290086  gpu:mi325x:8  idle
mi350x8-0      mi350x8  up  192  2064221  gpu:mi350x:8  idle
```

The running-state archive is in `rx-pyxis/runtime/` (for reference only — do not apply).

**Two findings:**

1. **Startup race**: the operator created workers while slurmrestd was not yet listening (`connection refused`); it retried automatically once it was ready — not a fault; judge readiness by the **NodeSet READY column**.
2. **rdma capacity drops to zero**: once the NICs move into the worker, rdma-shared-dp can no longer match devices → capacity becomes 0. Worker rebuilds depend on the "NIC returned → plugin re-enumerates → rescheduling" sequence.

**Entering a worker pod:** `kubectl exec -it <pod> -c slurmd -- bash` (**`-c slurmd` is mandatory**); or `srun -w <node> --pty bash`.

[↑ Back to TOC](#top)

---

<a id="poc7"></a>

## 7. pyxis container jobs: functionality, performance, isolation

**Scope**: this chapter runs on mi350x8; srun/sbatch are always submitted from **login** (the controller has no `--container-image`).

<a id="poc7-1"></a>

### 7.1 Basic container job (✅)

``` bash
srun -p mi350x8 --gres=gpu:8 \
  --container-image=docker://rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0 \
  bash -c "amd-smi"
```

First run 4m29s (20GB import → amd-smi lists **8 GPUs**, BDFs matching 3.2 one by one).

**Container persistence semantics and reuse:**

| Action | Behavior |
|------|------|
| No `--container-name` | Deleted when the job ends — re-imported on every run |
| **`--container-name=<name>`** | First import + keep → subsequent same-name loads in **seconds** |
| Re-import on the same pod | **~40s** (the intermediate layer lives in the pod's writable layer) |
| **`--container-save=/shared/<name>.sqsh`** | Export once → other nodes reference the `.sqsh` — **20GB×N downloads → 1** |

Retention lifetime = **pod lifetime**.

**Conclusion**: upstream `slurmd-pyxis` works with ROCm containers **out of the box, zero custom build**.

<a id="poc7-2"></a>

### 7.2 Full-stack verification (✅)

Script `rx-pyxis/test/7_2.sh` (self-contained: install + verify in one).

``` bash
# ① Upload to /shared → ② run (from login):
srun -p mi350x8 --gres=gpu:8 \
  --container-name=rocm-pt --container-writable --container-mounts=/shared:/shared \
  --container-image=docker://rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0 \
  bash /shared/pyxis-test/7_2.sh
```

**Result:**

``` text
== 2. GPU:   GPUs: 8   matmul OK on 8/8, cap (9,5)
== 3. RDMA:  uverbs: 8   8 HCAs: ionic_0-7   ionic_0: Active, 400 Gb/s
== 4. NIC:   fabric: 8 ports, MTU 4200
== 5. NFS:   write/read/delete OK
```

**Semantic findings:**

- **The container rootfs is read-only by default** — `--container-writable` is required to install packages. **name + writable = changes persist** (measured: tools installed by a previous job were all usable in this job without reinstalling).
- `--container-mounts=/shared:/shared` is mandatory — the container does not inherit pod volumes.

**Conclusion**: the in-container RDMA view is identical to running directly on the node — the namespace-inheritance theory of enroot is fully confirmed.

<a id="poc7-3"></a>

### 7.3 Interactive in-container verification

**Preferred: `srun --pty bash`** — a single command gets an interactive shell inside the container (exit releases it):

``` bash
srun -p mi350x8 --gres=gpu:1 \
  --container-name=rocm-pt --container-writable --container-mounts=/shared:/shared \
  --container-image=docker://rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0 \
  --pty bash
```

**Do you need to install software after entering?**

| How you entered | Install needed? |
|----------|--------|
| name + writable | **No** (previous installs are still there) |
| Fresh container (no name) | **Yes** (run `7_2.sh`) |
| After a worker pod rebuild | **Yes** (retention resets with the pod) |

torch / ROCm / amd-smi **never need installing** (bundled with the image).

**In-pod network interfaces** (`ip -br a`; a separate layer from the node side):

| Interface | Origin | IP |
|--------|------|-----|
| **eth0** | Cilium veth pair | `10.152.x.x/32` (pod IP) — all pod traffic goes through it |
| **fabric0-7** | Moved in by Multus host-device | `fe80::` only — RDMA-dedicated ports |

**Interactive-verification findings (5 data points):**

1. `amd-smi` bare command prints the full GPU table (no arguments needed)
2. MI350X presents in VF + SPX/NPS1 partition mode (288GB per GPU)
3. `rdma link`: `ionic_i ↔ fabric_i` 1:1 mapping — corroborates the 3.2 rail mapping at the RDMA layer
4. 8 RoCE v2 GIDs (fe80:: link-local) — same shape as mlx5 across vendors
5. The container network stack is the pod netns, fully inherited — enroot creates no new network namespace

**Alternative (resident job + nsenter):**

``` bash
sbatch -p mi350x8 --gres=gpu:1 --container-name=rocm-pt --container-writable \
  --container-mounts=/shared:/shared --container-image=docker://rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0 \
  --wrap="sleep infinity"
kubectl -n rx-pyxis exec -it rx-pyxis-slurm-worker-mi350x8-0 -c slurmd -- bash
nsenter -t <PID> -a -- bash      # PID = the sleep process owned by root
scancel <jobid>
```

<a id="poc7-4"></a>

### 7.4 Single-node 8-GPU AllReduce (busbw 367 GiB/s)

``` bash
sbatch -p mi350x8 -N1 --gres=gpu:8 --cpus-per-task=8 --mem=0 \
  --container-name=rocm-pt --container-writable --container-mounts=/shared:/shared \
  --container-image=docker://rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0 \
  --job-name=ar742 --output=/shared/pyxis-test/ar742-%j.out \
  --wrap="export MASTER_ADDR=127.0.0.1 MASTER_PORT=29518; python3 /shared/pyxis-test/7_4_ar_16g.py"
```

**Result (COMPLETED in 12 seconds):** busbw **367.00 GiB/s**, sample = 36×8⁵ exact match.

**Conclusion**: the container is not a performance boundary — enroot swaps only the rootfs; the device and interconnect views are inherited in full.

<a id="poc7-5"></a>

### 7.5 per-job GPU isolation (env soft isolation)

**Question**: in a `--gres=gpu:4` job, can the job reach GPUs 5-8?

**Result:** torch `device_count` = **4** (= requested count); mechanism: Slurm sets `CUDA_VISIBLE_DEVICES=0,1,2,3` + `ROCR_VISIBLE_DEVICES=0,1,2,3`.

**Conclusion: default isolation = env-filtered soft isolation.** A well-behaved runtime sees only the allocated GPUs ✓; but cgroup.conf has no `ConstrainDevices=yes` — **a process that clears the env can still touch all GPUs**. Production: multi-user setups must set `ConstrainDevices=yes`.

<a id="poc7-6"></a>

### 7.6 `ENROOT_RESTRICT_DEV` two-value comparison (the y value is unusable)

**Result:** with `y` the container fails to start — the enroot device hook needs to bind `/dev/log`, which the slurmd pod does not have. With `n` everything works.

**Conclusion:** the propagation path works (`--export` → Slurm env → enroot); **the y value is not usable out of the box in the Slinky pod context**. Production: the only hard-isolation path left is `ConstrainDevices=yes`.

[↑ Back to TOC](#top)

---

<a id="poc8"></a>

## 8. Cross-node 16-GPU AllReduce: GPU Direct RDMA (busbw 337.40 GiB/s)

Two mi325x8 nodes × 8 GPUs = 16 ranks, 16 GiB per rank — **the POC's final test**.

**Launch recipe (an sbatch script file, dynamic master selection, any node count):**

Script `rx-pyxis/test/8_ar2n.sbatch` (upload to `/shared` before submitting):

``` bash
#!/bin/bash
#SBATCH --job-name=ar2n
#SBATCH --partition=mi325x8
#SBATCH --nodes=2
#SBATCH --ntasks-per-node=1
#SBATCH --gres=gpu:8
#SBATCH --cpus-per-task=8
#SBATCH --mem=0
#SBATCH --output=/shared/pyxis-test/ar2n-%j.out

# Multi-node AllReduce sbatch script (POC ch.8). Works for any node count.
#
# WHERE THIS SCRIPT RUNS: on the first node of the allocation (Slurm behavior).
# This is irrelevant to correctness — the script is just an orchestrator;
# MASTER_NODE and NODE_LIST are computed deterministically (sorted hostname
# order, same answer on all nodes) and exported via Slurm env propagation.
#
# WHY NO CONTAINER FLAGS ON SBATCH: pyxis wraps the batch step in a container
# when container flags are given to sbatch — then scontrol/srun are unavailable
# inside the training image. Container flags go on srun.
#
# ENV PROPAGATION: exports here reach containers via Slurm → pyxis forwarding
# (same mechanism that delivers ROCR_VISIBLE_DEVICES).

# Full sorted hostname list (one per line) — each node finds its own position
NODES=$(scontrol show hostnames $SLURM_JOB_NODELIST)
export NODE_LIST="$NODES"

# Master = first node in sorted order (deterministic on all nodes)
MASTER_NODE=$(echo "$NODES" | head -n1)
export MASTER_NODE=$MASTER_NODE
export MASTER_ADDR=${MASTER_NODE}.slurm-workers-rx-pyxis-slurm.rx-pyxis.svc
echo "master=$MASTER_NODE nodes=[$(echo $NODES | tr '\n' ' ')]"

# One srun task per node, each inside a container.
srun --container-name=rocm-pt \
     --container-writable \
     --container-mounts=/shared:/shared \
     --container-image=/shared/rocm-pt.sqsh \
     bash /shared/pyxis-test/8_launch.sh
```

Submit: `sbatch /shared/pyxis-test/8_ar2n.sbatch` (change `--nodes=N` to run on N nodes)

**`8_launch.sh`** (`rx-pyxis/test/`; runs inside the container, receiving the env provided by sbatch):

``` bash
#!/bin/bash
# Per-node launcher for multi-node AllReduce (POC ch.8). Runs INSIDE each task's
# container (one srun task per node). Receives MASTER_NODE, MASTER_ADDR, and
# NODE_LIST from the sbatch wrapper (exported env forwarded by pyxis).
#
# Works for any node count: each node finds its position in the sorted
# NODE_LIST to derive its torchrun rank — rank 0 is the master (first in
# sorted order), others are rank 1, 2, 3, ...
#
# PITFALL avoided: SLURM_NODEID follows scheduler allocation order, NOT
# hostname order (measured: can be reversed). Rank is derived from the
# deterministic sorted list, never from NODEID.

export NCCL_DEBUG=INFO
export NCCL_CROSS_NIC=0
export NCCL_NET_DISABLE_INTRA=1
export NCCL_IB_TC=104
export NCCL_SOCKET_IFNAME=eth0
export NCCL_IB_HCA=mlx5_0,mlx5_1,mlx5_2,mlx5_3,mlx5_4,mlx5_5,mlx5_6,mlx5_7

# Find this node's position in the sorted list (line number = rank + 1)
MYPOS=$(echo "$NODE_LIST" | grep -n "^$(hostname)$" | cut -d: -f1)
RANK=$((MYPOS - 1))
echo "node=$(hostname) rank=$RANK (master=$MASTER_NODE)"

timeout 900 torchrun \
  --nnodes=$(echo "$NODE_LIST" | wc -l) \
  --nproc-per-node=8 \
  --node-rank=$RANK \
  --master-addr=$MASTER_ADDR \
  --master-port=29520 \
  /shared/pyxis-test/8_ar16.py
```

**NCCL environment variables, one by one** (the 6 exports at the top of the launch script — the key to correct cross-node networking):

| Variable | Why |
|------|--------|
| `NCCL_DEBUG=INFO` | Enables transport-path logging — the evidence behind this chapter's "transport verdict" |
| `NCCL_CROSS_NIC=0` | Rail lock: send/receive pinned to the same NIC, matching the `GPU_i ↔ fabric_i` topology (3.2) |
| `NCCL_NET_DISABLE_INTRA=1` | Intra-node traffic never uses the NICs — the 8 GPUs connect directly within the XGMI domain |
| `NCCL_IB_TC=104` | QoS traffic class of the DO fabric network |
| `NCCL_SOCKET_IFNAME=eth0` | Bootstrap sockets **use only** eth0 (note: this is an `=` assignment — writing `==` turns it into an **exclusion** of eth0); eth0 is the pod's only routable interface |
| `NCCL_IB_HCA=mlx5_0..7` | Verbs data-plane whitelist — fabric ports only |

**Why rank doesn't use `SLURM_NODEID`**: measured — NODEID follows **scheduler allocation order**, which can be reversed relative to hostname order (this experiment happened to hit one of each) — using it directly as the rendezvous rank hangs torchrun. The launch script therefore derives rank from the **hostname position** in NODE_LIST, and master likewise is the first node in sorted order — each node derives it independently, the whole cluster reaches the same answer, independent of scheduling order.

**Result (job 23, COMPLETED in 11 seconds):** busbw **337.40 GiB/s**, sample = 136×16⁵ exact match.

**Both scripts hard-code no node count** — change the `--nodes=N` number to scale; the launch script derives rank automatically from NODE_LIST position. Re-test (jobs 24/25): the scheduler put mi325x8-1 first in NODELIST (the exact opposite ordering of the first run); dynamic master selection adapted correctly, busbw **336.96 / 336.27 GiB/s** (consistent with job 23).

**Transport paths (settled from the NCCL log):**

| Traffic | Transport |
|------|------|
| **Cross-node** | **`NET/IB/0/GDRDMA`** — fabric RoCE verbs + **GPU Direct RDMA** (line-472 evidence) |
| Intra-node | **XGMI** (within the Infinity Fabric domain) — labeled `P2P/IPC` in the NCCL log |

[↑ Back to TOC](#top)

---

<a id="poc9"></a>

## 9. Conclusions

<a id="poc9-1"></a>

### 9.1 Overall conclusion

**POC goal achieved**: the customer requirement — "slurmd worker pods launch containers when running jobs" — is fully implemented with **pyxis + enroot** on AMD GPUs + DOKS (K8S 1.37) + Slinky, with **no performance penalty**:

| Aspect | Conclusion |
|------|------|
| **Feasibility** | `srun/sbatch --container-image` → enroot → GPU/RDMA/NIC/NFS all accessible in-container |
| **Performance** | 367 GiB/s single-node, 337 GiB/s across two nodes (**GPU Direct RDMA**) — the container is not a performance boundary |
| **Isolation** | Env soft isolation (fine for a single administrator; multi-user must configure `ConstrainDevices`) |
| **Operability** | Three-tier sbatch launch recipe, `--container-save` cross-node reuse |

<a id="poc9-2"></a>

### 9.2 Key numbers

| Item | Value |
|----|-----|
| **mi350x8 single-node 8-GPU AllReduce** | **busbw 367.00 GiB/s** |
| **mi325x8 two-node 16-GPU AllReduce** | **busbw 337.40 GiB/s, GDRDMA** |
| First container job | 4m29s (20GB import); named reuse in seconds |
| Correctness | All exact matches |

<a id="poc9-3"></a>

### 9.3 Findings

| # | Finding | Chapter |
|---|------|------|
| 1 | DOKS 1.37 GPU device plugin not enabled by default | 1.3 |
| 2 | MI350X/MI325X NIC vendors differ; 64 renderD = per GPU 1 primary + 7 xcp | 1.4/3.2 |
| 3 | Rail mapping identical across both node types | 3.2/7.3 |
| 4 | libionic belongs in the training-container layer | 4.3/7.2 |
| 5 | Startup race + rdma capacity dropping to zero | 6.2.3 |
| 6 | Container rootfs read-only by default; name+writable retention | 7.2 |
| 7 | GPU isolation = env soft isolation | 7.5 |
| 8 | `ENROOT_RESTRICT_DEV=y` unusable in the pod context | 7.6 |
| 9 | **`SLURM_NODEID` can be reversed vs hostname order** | 8 |
| 10 | pyxis three-tier launch pattern | 8 |

<a id="poc9-4"></a>

### 9.4 Production deployment checklist

1. **Multi-user**: `ConstrainDevices=yes` + SSSD/LDAP + non-root users
2. **Training image hardening**: rocm/pytorch + libionic + tools → Dockerfile
3. **Security tightening**: SSH source restrictions, tighter NFS exports, NetworkPolicy
4. **Scale-out**: image pre-warming, node-disk writable-layer space, KEDA (not verified)
5. **Operations**: upgrade drills, monitoring and alerting

<a id="poc9-5"></a>

### 9.5 Not tested / follow-ups

Multi-user identity (SSSD), autoscaling, MI350X cross-node (impossible with a single node), slurm-bridge comparison, upgrade drills.

<a id="poc9-6"></a>

### 9.6 Environment disposal

The `rs-slinky-poc` cluster is kept or destroyed as needed (this package reproduces a rebuild end to end). Deliverables: this directory = the concepts document + this experiment record + all deployment and test artifacts.

[↑ Back to TOC](#top)

---

## References

| Source | Link | Contents |
|------|------|------|
| DO official: multi-node GPU cluster configuration | https://docs.digitalocean.com/products/kubernetes/how-to/configure-multinode-gpus/ | DOKS-side configuration guide for fabric GPU nodes (NAD/Multus/RDMA); the basis of this POC's ch. 3 |
| Pyxis (NVIDIA) | https://github.com/NVIDIA/pyxis | SPANK plugin source and parameter documentation |
| Enroot (NVIDIA) | https://github.com/NVIDIA/enroot | Daemonless runtime source and design docs |
| AMD Enroot/Pyxis guide | https://instinct.docs.amd.com/projects/container-toolkit/en/latest/container-runtime/enroot-pyxis-installation.html | gres recipe, device-level isolation |
| Slinky upstream | https://github.com/SlinkyProject/slurm-operator | Operator source, charts, compatibility matrix |
| Issue #238 | https://github.com/SlinkyProject/slurm-operator/issues/238 | Tracking of slurmd privileged being non-configurable |

---

<a id="appendix"></a>

## Appendix: full cluster inventory (`kubectl get all -A`)

Measured 2026-12-27; a snapshot of the running cluster (all resources after POC completion; for troubleshooting and post-rebuild diffing).

``` text
NAMESPACE      NAME                                                    READY   STATUS    RESTARTS   AGE
cert-manager   pod/cert-manager-6fdc8fd6dd-ms54c                       1/1     Running   0          5h6m
cert-manager   pod/cert-manager-cainjector-694d8fbcf6-4vmqf            1/1     Running   0          5h6m
cert-manager   pod/cert-manager-webhook-d6465bf95-jrjvl                1/1     Running   0          5h6m
kube-system    pod/amd-gpu-device-plugin-jhsbw                         1/1     Running   0          10h
kube-system    pod/amd-gpu-device-plugin-m999m                         1/1     Running   0          10h
kube-system    pod/amd-gpu-device-plugin-qwd7j                         1/1     Running   0          10h
kube-system    pod/cilium-8t7vf                                        2/2     Running   0          11h
kube-system    pod/cilium-8tm6z                                        2/2     Running   0          11h
kube-system    pod/cilium-g5l2q                                        2/2     Running   0          11h
kube-system    pod/cilium-mv4vb                                        2/2     Running   0          11h
kube-system    pod/cilium-nqd4v                                        2/2     Running   0          11h
kube-system    pod/coredns-69d4d7b45f-hs4hh                            1/1     Running   0          11h
kube-system    pod/coredns-69d4d7b45f-k28sj                            1/1     Running   0          11h
kube-system    pod/coredns-69d4d7b45f-rbphz                            1/1     Running   0          11h
kube-system    pod/csi-do-node-6brbz                                   2/2     Running   0          11h
kube-system    pod/csi-do-node-99s4k                                   2/2     Running   0          11h
kube-system    pod/csi-do-node-dtc2w                                   2/2     Running   0          11h
kube-system    pod/csi-do-node-kwd2g                                   2/2     Running   0          11h
kube-system    pod/csi-do-node-kwddq                                   2/2     Running   0          11h
kube-system    pod/do-node-agent-amd-device-metrics-exporter-8gl9r     3/3     Running   0          11h
kube-system    pod/do-node-agent-amd-device-metrics-exporter-s62lv     3/3     Running   0          11h
kube-system    pod/do-node-agent-amd-device-metrics-exporter-xklxb     3/3     Running   0          11h
kube-system    pod/do-node-agent-rl9gw                                 1/1     Running   0          11h
kube-system    pod/do-node-agent-zbhmj                                 1/1     Running   0          11h
kube-system    pod/doks-telemetry-config-reloader-7vkdb                1/1     Running   0          11h
kube-system    pod/doks-telemetry-config-reloader-gth6v                1/1     Running   0          11h
kube-system    pod/doks-telemetry-config-reloader-s2j9p                1/1     Running   0          11h
kube-system    pod/doks-telemetry-config-reloader-wkz96                1/1     Running   0          11h
kube-system    pod/doks-telemetry-config-reloader-x7t6f                1/1     Running   0          11h
kube-system    pod/hubble-relay-657b6f4f95-fbzrx                       1/1     Running   0          11h
kube-system    pod/hubble-ui-6847f97485-tb2mh                          2/2     Running   0          11h
kube-system    pod/konnectivity-agent-f8f489d89-67mhb                  1/1     Running   0          11h
kube-system    pod/konnectivity-agent-f8f489d89-lwnzv                  1/1     Running   0          11h
kube-system    pod/kube-multus-ds-586wb                                1/1     Running   0          9h
kube-system    pod/kube-multus-ds-6vd8w                                1/1     Running   0          9h
kube-system    pod/kube-multus-ds-7fhqt                                1/1     Running   0          9h
kube-system    pod/kube-multus-ds-fbvrr                                1/1     Running   0          9h
kube-system    pod/kube-multus-ds-vz8hg                                1/1     Running   0          9h
kube-system    pod/nfs-common-installer-268qg                          1/1     Running   0          9h
kube-system    pod/nfs-common-installer-29f7n                          1/1     Running   0          9h
kube-system    pod/nfs-common-installer-d545v                          1/1     Running   0          9h
kube-system    pod/nfs-common-installer-jhks9                          1/1     Running   0          9h
kube-system    pod/nfs-common-installer-r2tx2                          1/1     Running   0          9h
kube-system    pod/rdma-shared-dp-ds-28r42                             1/1     Running   0          11h
kube-system    pod/rdma-shared-dp-ds-nzvmr                             1/1     Running   0          11h
kube-system    pod/rdma-shared-dp-ds-q5bq5                             1/1     Running   0          11h
kube-system    pod/ssh-pubkey-installer-9mh54                          1/1     Running   0          9h
kube-system    pod/ssh-pubkey-installer-cdm82                          1/1     Running   0          9h
kube-system    pod/ssh-pubkey-installer-ll58j                          1/1     Running   0          9h
kube-system    pod/ssh-pubkey-installer-t86gv                          1/1     Running   0          9h
kube-system    pod/ssh-pubkey-installer-wn7zz                          1/1     Running   0          9h
mariadb        pod/mariadb-0                                           1/1     Running   0          5h17m
mariadb        pod/mariadb-operator-9dc5f699-zm2jl                     1/1     Running   0          5h18m
mariadb        pod/mariadb-operator-cert-controller-585c6cd574-8cfdf   1/1     Running   0          5h18m
mariadb        pod/mariadb-operator-webhook-85bf77cb-tvbjp             1/1     Running   0          5h18m
rx-pyxis       pod/rx-pyxis-slurm-accounting-0                         1/1     Running   0          4h56m
rx-pyxis       pod/rx-pyxis-slurm-controller-0                         2/2     Running   0          4h56m
rx-pyxis       pod/rx-pyxis-slurm-login-pyxis-56b8d5dc7-glx99          1/1     Running   0          4h56m
rx-pyxis       pod/rx-pyxis-slurm-restapi-c84f78464-f2fdp              1/1     Running   0          4h56m
rx-pyxis       pod/rx-pyxis-slurm-worker-mi325x8-0                     2/2     Running   0          4h55m
rx-pyxis       pod/rx-pyxis-slurm-worker-mi325x8-1                     2/2     Running   0          4h55m
rx-pyxis       pod/rx-pyxis-slurm-worker-mi350x8-0                     2/2     Running   0          4h55m
slinky         pod/slurm-operator-57b7b76f94-2nj99                     1/1     Running   0          5h6m
slinky         pod/slurm-operator-webhook-b79574564-5fcck              1/1     Running   0          5h6m

NAMESPACE      NAME                                   TYPE           CLUSTER-IP      EXTERNAL-IP       PORT(S)                  AGE
cert-manager   service/cert-manager                   ClusterIP      10.120.67.124   <none>            9402/TCP                 5h6m
cert-manager   service/cert-manager-cainjector        ClusterIP      10.120.91.92    <none>            9402/TCP                 5h6m
cert-manager   service/cert-manager-webhook           ClusterIP      10.120.80.34    <none>            443/TCP,9402/TCP         5h6m
default        service/kubernetes                     ClusterIP      10.120.64.1     <none>            443/TCP                  11h
kube-system    service/cilium-agent                   ClusterIP      None            <none>            9964/TCP                 11h
kube-system    service/hubble-metrics                 ClusterIP      None            <none>            9965/TCP                 11h
kube-system    service/hubble-peer                    ClusterIP      10.120.91.35    <none>            443/TCP                  11h
kube-system    service/hubble-relay                   ClusterIP      10.120.91.174   <none>            80/TCP                   11h
kube-system    service/hubble-ui                      ClusterIP      10.120.74.21    <none>            80/TCP                   11h
kube-system    service/kube-dns                       ClusterIP      10.120.64.10    <none>            53/UDP,53/TCP,9153/TCP   11h
mariadb        service/mariadb                        ClusterIP      10.120.88.76    <none>            3306/TCP                 5h17m
mariadb        service/mariadb-internal               ClusterIP      None            <none>            3306/TCP                 5h17m
mariadb        service/mariadb-operator-webhook       ClusterIP      10.120.89.45    <none>            443/TCP                 5h18m
rx-pyxis       service/rx-pyxis-slurm-accounting      ClusterIP      10.120.66.187   <none>            6819/TCP                 4h56m
rx-pyxis       service/rx-pyxis-slurm-controller      ClusterIP      10.120.78.227   <none>            6817/TCP                 4h56m
rx-pyxis       service/rx-pyxis-slurm-login-pyxis     LoadBalancer   10.120.90.173   134.209.140.241   22:31989/TCP             4h56m
rx-pyxis       service/rx-pyxis-slurm-restapi         ClusterIP      10.120.69.33    <none>            6820/TCP                 4h56m
rx-pyxis       service/slurm-workers-rx-pyxis-slurm   ClusterIP      None            <none>            6818/TCP                 4h56m
slinky         service/slurm-operator                 ClusterIP      None            <none>            8080/TCP,8081/TCP        5h6m
slinky         service/slurm-operator-webhook         ClusterIP      10.120.93.6     <none>            443/TCP,8081/TCP         5h6m

NAMESPACE     NAME                                                       DESIRED   CURRENT   READY   UP-TO-DATE   AVAILABLE   NODE SELECTOR                                                               AGE
kube-system   daemonset.apps/amd-gpu-device-plugin                       3         3         3       3            3           doks.digitalocean.com/gpu-brand=amd,kubernetes.io/os=linux                  10h
kube-system   daemonset.apps/cilium                                      5         5         5       5           5           kubernetes.io/os=linux                                                      11h
kube-system   daemonset.apps/csi-do-node                                 5         5         5       5           5           kubernetes.io/os=linux                                                      11h
kube-system   daemonset.apps/do-node-agent                               2         2         2       2           2           kubernetes.io/os=linux                                                      11h
kube-system   daemonset.apps/do-node-agent-amd-device-metrics-exporter   3         3         3       3           3           kubernetes.io/os=linux                                                      11h
kube-system   daemonset.apps/do-node-agent-nvidia-dcgm-exporter          0         0         0       0            0           kubernetes.io/os=linux                                                      11h
kube-system   daemonset.apps/doks-telemetry-config-reloader              5         5         5       5           5           kubernetes.io/os=linux                                                      11h
kube-system   daemonset.apps/kube-multus-ds                              5         5         5       5           5           <none>                                                                      9h
kube-system   daemonset.apps/nfs-common-installer                        5         5         5       5           5           <none>                                                                      9h
kube-system   daemonset.apps/rdma-shared-dp-ds                           3         3         3       3           3           doks.digitalocean.com/is-gpu-fabric-connected=true,kubernetes.io/os=linux   11h
kube-system   daemonset.apps/ssh-pubkey-installer                        5         5         5       5           5           <none>                                                                      9h

NAMESPACE      NAME                                               READY   UP-TO-DATE   AVAILABLE   AGE
cert-manager   deployment.apps/cert-manager                       1/1     1            1           5h6m
cert-manager   deployment.apps/cert-manager-cainjector            1/1     1            1           5h6m
cert-manager   deployment.apps/cert-manager-webhook               1/1     1            1           5h6m
kube-system    deployment.apps/coredns                            3/3     3            3           11h
kube-system    deployment.apps/hubble-relay                       1/1     1            1           11h
kube-system    deployment.apps/hubble-ui                          1/1     1            1           11h
kube-system    deployment.apps/konnectivity-agent                 2/2     2            2           11h
mariadb        deployment.apps/mariadb-operator                   1/1     1            1           5h18m
mariadb        deployment.apps/mariadb-operator-cert-controller   1/1     1            1           5h18m
mariadb        deployment.apps/mariadb-operator-webhook           1/1     1            1           5h18m
rx-pyxis       deployment.apps/rx-pyxis-slurm-login-pyxis         1/1     1            1           4h56m
rx-pyxis       deployment.apps/rx-pyxis-slurm-restapi             1/1     1            1           4h56m
slinky         deployment.apps/slurm-operator                     1/1     1            1           5h6m
slinky         deployment.apps/slurm-operator-webhook             1/1     1            1           5h6m

NAMESPACE   NAME                                          READY   AGE
mariadb     statefulset.apps/mariadb                      1/1     5h17m
rx-pyxis    statefulset.apps/rx-pyxis-slurm-accounting   1/1     4h56m
rx-pyxis    statefulset.apps/rx-pyxis-slurm-controller   1/1     4h56m
```

[↑ Back to TOC](#top)
