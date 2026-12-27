<a id="top"></a>

# Containerized Jobs: Pyxis + Enroot Principles and Design

> *English version of [containerized-jobs-concepts.md](containerized-jobs-concepts.md).*
>
> This document is the **principles and design** document for **Slurm-native containerized jobs** (daemonless container jobs): letting the slurmd worker pods of Slinky (Slurm in Kubernetes — Slurm components running as pods, jobs executed inside slurmd pods) launch containers while running jobs — without borrowing the host Docker daemon, using pyxis (a Slurm SPANK plugin) + enroot (a daemonless runtime) to implement `srun/sbatch --container-image`.
>
> **Sources and credibility**
> - Slinky parts: upstream SlinkyProject/slurm-operator repository documentation (read); industry parts come from web research in 2026-12 — the official AMD Instinct Container Toolkit documentation (dedicated Enroot/Pyxis chapter), TensorWave (MI325X cloud, pyxis in production), and OLCF Frontier / CSC LUMI container documentation (the other school, Apptainer/SingularityCE, for contrast) — mostly first-party accounts from vendors and supercomputing centers.
> - Content marked **"verified in the POC"** comes from `containerized-jobs-poc-en.md` (completed; busbw 367/337 GiB/s); unmarked content is from document study or inference.
>
> Naming convention: this document calls this route **"Slurm-native containerized jobs (Pyxis + Enroot, daemonless)"** — the container is part of Slurm's job semantics, not a detour around Slurm borrowing a host daemon. The comparison topologies are DooD (Docker-out-of-Docker) and DinD (Docker-in-Docker).

## Table of Contents

- **[1. Solution Positioning](#cj1)**
  - [1.1 One-sentence Definition](#cj1-1)
  - [1.2 What Problem It Solves](#cj1-2)
  - [1.3 Industry Adoption](#cj1-3)
- **[2. Components and How It Works](#cj2)**
  - [2.1 pyxis and enroot](#cj2-1)
  - [2.2 How It Works](#cj2-2)
  - [2.3 Topology Comparison](#cj2-3)
  - [2.4 Namespace Principles](#cj2-4)
  - [2.5 The Two-Layer Image Model](#cj2-5)
- **[3. GPU/RDMA and Isolation](#cj3)**
  - [3.1 AMD GPU Specifics](#cj3-1)
  - [3.2 How RDMA Devices and NICs Reach the Container](#cj3-2)
  - [3.3 The per-job GPU Isolation Propagation Chain](#cj3-3)
- [References](#cj4)

---

<a id="cj1"></a>

## 1. Solution Positioning

<a id="cj1-1"></a>

### 1.1 One-sentence Definition

**Users still submit ordinary sbatch/srun jobs with one extra parameter** — `srun --container-image=rocm/pytorch ...` — and the job runs inside the container filesystem converted from that OCI image. The container has no lifecycle infrastructure of its own: **no daemon, no nested K8S/Docker objects — it is a plain child process of slurmd**, and Slurm's scheduling, cgroups, and accounting remain fully effective over it.

Three names:

| Name | What it is |
|------|------------|
| **pyxis** | NVIDIA's open-source Slurm **SPANK plugin**: injects `--container-image` and related parameters into sbatch/srun, invokes enroot on the slurmd side |
| **enroot** | NVIDIA's open-source **daemonless container runtime**: OCI image → squashfs → launched as an ordinary process |
| **SPANK** | Slurm's plugin mechanism (Slurm Plug-in Architecture for Nodes): hooks callbacks into every stage of the job lifecycle |

<a id="cj1-2"></a>

### 1.2 What Problem It Solves

**The requirement**: slurmd worker pods must be able to launch containers while running tasks (training containers, carrying their own complete software stack).

**Why borrowing the host Docker (DooD) doesn't work**: DOKS nodes run containerd — **there is no dockerd** (verified in the POC); installing Docker yourself is unsupported and lost on node rebuild. DooD also has two hard conflicts with Slurm semantics: the container **floats outside the slurmd cgroup** (accounting/memory control blind), and it is invisible to the K8S layer too.

**pyxis + enroot is the Slurm-native answer to the same requirement**:

| Customer model (DooD style) | This solution's equivalent | Status |
|---|---|---|
| Mount `docker.sock` to start sibling containers | pyxis imports + starts containers inside the slurmd pod, no daemon | ✅ POC all passing |
| `docker run --privileged` | **Not needed** — the slurmd pod is already privileged (hardcoded by the operator) | ✅ Covered by design |
| `docker run --network host` | **Not needed** — the enroot container inherits the slurmd pod's network namespace | ✅ Covered by design |
| `docker run --ipc host` | **Not needed** — the container shares slurmd's IPC ns | ✅ Covered by design |
| `docker run --gpus all` | Device files are already delivered into the slurmd pod by the device plugin | ✅ Verified in the POC |
| `-v /data` | `--container-mounts=/shared:/shared` | ✅ Verified in the POC |

**Additional benefits over DooD**: the training container lives inside the slurmd cgroup — Slurm accounting (AllocTRES, sacct), memory overcommit control, and scale-down drain semantics all remain effective; the K8S layer can `kubectl exec/logs` into slurmd for troubleshooting.

<a id="cj1-3"></a>

### 1.3 Industry Adoption

| Who | Uses what | Relation to this solution |
|----|--------|----------------|
| **AMD (official)** | Dedicated Enroot + Pyxis chapter (Instinct Container Toolkit docs) | The most authoritative AMD-side endorsement |
| **TensorWave** (MI325X GPU cloud) | pyxis in production | Same hardware, directly comparable |
| **Frontier** (OLCF) | Apptainer (the other school) | Contrast: explicit user invocation, also daemonless |
| **LUMI** (CSC) | SingularityCE (the other school) | Same as above |
| NVIDIA / Slinky | Official pyxis support + dedicated images | A ready-made foundation for the K8S scenario |

**The dividing line between the two schools**: pyxis+enroot is "Slurm-parameter-native" (`--container-image` grows on sbatch/srun); Apptainer/SingularityCE is "explicit user invocation" (`srun singularity exec ...`). Both belong to the daemonless school and can coexist on the same NodeSet.

---

<a id="cj2"></a>

## 2. Components and How It Works

<a id="cj2-1"></a>

### 2.1 pyxis and enroot

| | pyxis (Slurm side) | enroot (runtime side) |
|---|---------|---------|
| Form | SPANK plugin (`.so`), configured in `plugstack.conf` | Command-line toolset, no daemon |
| Responsibility | Intercepts `--container-*` parameters; invokes enroot to convert and start | OCI image → squashfs → starts as an ordinary process |
| Version | v0.20.0 | 3.5.0 |
| Official Slinky support | ✅ dedicated images `slurmd-pyxis` / `login-pyxis` | ✅ packaged inside those images |

**What pyxis is:** a Slurm SPANK plugin compiled to a `.so`, "grown into" sbatch/srun's argument parsing and job execution path. The SPANK mechanism lets a plugin hook callbacks into three contexts of the job lifecycle:

| SPANK context | Where it runs | What pyxis does there |
|--------------|--------|-------------------|
| **local** | Inside the sbatch/srun process on the submitting side | Parses `--container-image` and related parameters, writes them into the job's environment and description |
| **allocator** | slurmctld's job allocation stage | Propagates the container configuration (ensures consistency across nodes of a multi-node job) |
| **remote** | Inside slurmd on every compute node | **The core work**: invokes enroot import (pulls the image, converts to squashfs) → enroot start (mounts and starts the container) → the job process runs inside the container |

Parameters pyxis adds (common to srun/sbatch):

| Parameter | Effect |
|------|------|
| `--container-image=<URI>` | OCI image (`docker://`) or a `.sqsh` file path |
| `--container-name=<name>` | Names the container — reuses the cache across jobs (deleted when the task ends if unspecified) |
| `--container-mounts=src:dst` | bind mount into the container (e.g. `/shared:/shared`) |
| `--container-writable` | Makes the container rootfs writable (read-only by default — image immutability semantics) |
| `--container-save=<path>` | Exports the container as `.sqsh` after the job ends (for other nodes to reference) |
| `--container-env=<var>` | Names environment variables to pass through to the container |
| `--container-workdir` | Working directory inside the container |
| `--container-unshare=net` | Optional: creates a separate network namespace for the container (not created by default — pod network inherited) |

pyxis does not do containers itself — it is the **orchestrator**: parses parameters → delegates the work to enroot → manages cache paths (`/run/pyxis/<uid>/<name>.squashfs`) → cleanup.

**What enroot is:** a daemonless container runtime command-line toolset (`enroot import/start/exec/create`), open-sourced by NVIDIA. The fundamental difference from Docker/containerd is the **absence of a daemon** — every command runs once and exits, and the container is just an ordinary process:

| | Docker | enroot |
|---|--------|--------|
| Architecture | dockerd daemon + container processes | **No daemon** — tools exit when done; container processes belong directly to the caller |
| Image format | Layered overlay (AUFS/overlay2) | **squashfs** (read-only, single file, mount and go) |
| Isolation | Creates all namespaces (net/ipc/pid/mount/uts) | **Creates only a mount ns** (swaps the rootfs); network/IPC/devices inherited from the parent process |
| cgroup | Container gets its own cgroup | **No nested cgroup** — the container process lives in the caller's cgroup |
| Image storage | `/var/lib/docker` (global image store) | `.sqsh` files (stored per user/name, paths managed by pyxis) |

enroot's three-step flow:

```
enroot import docker://rocm/pytorch:latest
      │  Pulls OCI layers from the registry → converts into a single squashfs file (.sqsh)
      ▼
enroot create rocm+pytorch+latest.sqsh
      │  Unpacks the squashfs into a directory structure (rootfs)
      ▼
enroot start rocm+pytorch+latest
      │  clone(CLONE_NEWNS) → mounts the rootfs → execs the user command
      ▼
  Container process = a child of slurmd, an ordinary Linux process
```

Key design decision: **enroot does not create separate network/PID/IPC namespaces** — the container process sees the same network interfaces, process list, and shared memory as its parent (slurmd). This is exactly what the HPC scenario wants: the container is "a different software stack", not "an isolation unit".

Wiring it into Slinky needs only one key configuration:

```yaml
configFiles:
  plugstack.conf: |
    include /usr/share/pyxis/*     # must be a wildcard
```

Plus one discipline: **a SPANK plugin only takes effect on nodes where it is installed** — pyxis jobs must be constrained to a dedicated NodeSet (`--partition` / `--constraint`). Installation paths: the AMD guide is manual deb installation on bare-metal Slurm (enroot 3.5.0 + pyxis v0.20.0 via `make deb` + hand-written plugstack.conf); **Slinky provides ready-made images** — all you need is the `plugstack.conf` snippet in values. Detail: inside sbatch, a `#` in the image URI must be escaped (`nvcr.io\#...`).

<a id="cj2-2"></a>

### 2.2 How It Works

```
① User: srun -p pyxis --gres=gpu:4 --container-image=rocm/pytorch:latest python3 train.py
      ▼
② pyxis (login-side SPANK): registers the --container-* parameters into the job description
      ▼
③ slurmctld schedules normally (no different from an ordinary job: GRES, partition, accounting)
      ▼
④ pyxis (slurmd-side SPANK): checks the local cache; on miss, enroot import docker:// → .sqsh
      ▼
⑤ enroot start: mounts the squashfs as the container root filesystem; the job process runs as a child of slurmd
      ▼
⑥ Job ends, the container filesystem is unmounted; --container-name reuses, --container-save exports
```

The key point: **Slurm is in the loop the whole time** — the container is just an attribute of the execution environment, not an independent entity bypassing the scheduler.

<a id="cj2-3"></a>

### 2.3 Topology Comparison: This Solution vs DooD vs DinD

| | **This solution (pyxis+enroot)** | DooD | DinD |
|---|---|---|---|
| Topology | Container = a child process of slurmd | pod → host dockerd → sibling container | another dockerd running inside the pod |
| Daemon dependency | **None** | Host dockerd (**absent** on DOKS) | in-pod dockerd (requires privilege + double overlay) |
| Slurm cgroup/accounting | ✅ fully effective | ❌ container outside the cgroup | ❌ nested cgroup |
| K8S visibility | ✅ kubectl exec/logs covers it | ❌ | ⚠️ only the DinD pod is visible |
| Privilege requirement | enroot unprivileged by default | pod must mount the host socket | pod must be privileged |
| GPU delivery | Device files already in the pod | host-docker GPU toolchain problems | devices must be passed through another layer |

**The common industry phrasing: "daemonless / containers-as-processes"** — the container is a process group, not an isolation unit.

<a id="cj2-4"></a>

### 2.4 Namespace Principles: How the Container Reaches the Worker Pod's Resources

**One sentence:** the enroot container **creates only a mount namespace** (swaps the rootfs); the network/IPC/device views **are all inherited from the worker pod** — the container is not an isolation unit, just "a process group with a different filesystem".

**First layer: K8S delivers resources to the worker pod:**

| Resource | Delivery mechanism | Landing point |
|------|----------|------|
| GPUs (`/dev/kfd`, renderD) | AMD device plugin | device files |
| RDMA verbs (uverbs) | rdma-shared-dp | device files |
| fabric0-7 | Multus host-device moves the whole NIC in | **pod netns** |
| eth0 (pod IP) | Cilium CNI | pod netns |
| NFS `/shared` | kubelet mount | **pod mount ns** |

**Second layer: enroot start does only clone(CLONE_NEWNS):**

```
enroot start container process = clone(CLONE_NEWNS only)
  ├── new mount ns: squashfs/overlay as the new rootfs
  └── everything else inherited from the worker pod:
      netns (eth0 + fabric0-7), IPC, /dev
```

**The one exception: NFS — the reason `--container-mounts` exists.** NFS is a mount point in the pod's mount ns, and enroot happens to create a new mount ns — **the mount tree is isolated, so pod mount points are invisible by default**. `--container-mounts=/shared:/shared` = enroot performing an **explicit bind mount** inside the container's mount ns.

**Contrast with docker:**

| | docker container | enroot container |
|---|---|---|
| New netns | **Created by default** → needs `--net=host` | **Not created** → eth0/fabric shared for free |
| Devices | passed explicitly via `--device`/`--gpus` | the pod's /dev view directly visible |
| Design philosophy | container = **isolation unit** | container = **software environment** (isolation is left to Slurm cgroups) |

**Evidence anchor**: POC 7.3's `ip -br a` (eth0 inside the container = the worker pod IP, and the fabric0-7 fe80 addresses and GID tables correspond one-to-one).

<a id="cj2-5"></a>

### 2.5 The Two-Layer Image Model: the slurmd Base and the Training Container

**One sentence:** the image system has two layers — the **slurmd pod base** (upstream `slurmd-pyxis`, containing slurmd + pyxis + enroot, **no compute stack**) and the **training container** (specified by the user via `--container-image`; ROCm/torch/RCCL/ibverbs all live in this layer).

| Layer | Image | What's inside | Who decides |
|----|------|----------|--------|
| **slurmd base** | `ghcr.io/slinkyproject/slurmd-pyxis:26.05-ubuntu26.04` | slurmd + pyxis + enroot; **no ROCm/torch** | the platform team |
| **training container** | specified via `--container-image=` | the entire compute and communication stack | the user, per job |

**The two image layers are pulled by different components ("who pulls"):**

| | slurmd base | training container |
|---|---|---|
| Who pulls | **kubelet** (at pod creation) | **enroot** (at job start) |
| Reuse | managed by K8S, no re-pull on pod rebuild | pyxis caches by image/name; `--container-name` with the same name loads in seconds; `--container-save` can export `.sqsh` for other nodes |

Three practical consequences (verified in the POC): ① **each node pulls its own copy** — N nodes = N × 20GB; mitigation: save/sqsh export across nodes. ② **the first job has a minutes-long cold start**, afterwards the cache loads in seconds. ③ the cache follows the **pod lifecycle** (wiped on rebuild).

**The fundamental difference from the run-directly approach**: running directly layers ROCm into the slurmd image (GB-scale); pyxis's slurmd base is only a few hundred MB — switching software stacks = switching the `--container-image` parameter, workers untouched.

**For production**: bake everything that must be installed (libionic, tools) into the training image's Dockerfile — jobs then use read-only containers with zero runtime installation.

---

<a id="cj3"></a>

## 3. GPU/RDMA and Isolation

<a id="cj3-1"></a>

### 3.1 AMD GPU Specifics

This route is an NVIDIA product, but **for AMD it actually removes one step**:

1. **NVIDIA needs "injection"; AMD never injects in the first place.** NVIDIA's enroot must cooperate with the container runtime to inject the host's `libcuda` into the container (driver userspace must match the kernel driver version); AMD's design puts **the entire ROCm userspace in the image** (`rocm/pytorch` etc. carry it), and the host provides only the `amdgpu` kernel driver + device files. **enroot has no AMD injection hook, so ROCm images run with zero friction** (verified in the POC: the upstream `slurmd-pyxis` works with ROCm containers out of the box).
2. **The device path is already wired** (verified in the POC): the DOKS AMD device plugin delivers `/dev/kfd` + `/dev/dri/renderD*` into the slurmd pod; the enroot container is a slurmd child process, so devices are visible for free.
3. **per-job GPU isolation uses AMD's official recipe**: `gres.conf` with `Type=rocm File=/dev/dri/renderD128` device-file binding — see the propagation chain in 3.3.
4. **The image is the environment**: ROCm version-compatibility constraints move from "the node image" to "the user's container image" — the ROCm inside the image must be compatible with the host `amdgpu` kernel driver.

<a id="cj3-2"></a>

### 3.2 How RDMA Devices and NICs Reach the Container

**One sentence: no "passing" step is needed at all** — all of K8S's delivery happens at the worker pod layer; the enroot container is a child of slurmd, and both RDMA layers the pod obtained are inherited by the container for free. The userspace libraries are mostly built into the image; the only thing you must add yourself is the MI350X's ionic provider (see below).

**Layer 1: verbs device files (`rdma/fabric*` resources)**

```
values request rdma/fabric0-7 (pod level)
  → rdma-shared-dp delivers /dev/infiniband/uverbs* into the worker pod
  → enroot start does not prune /dev: the container shares the pod's device files
  → NCCL/RCCL + libibverbs inside the image open() them and communicate directly
```

**Layer 2: fabric NICs (Multus NAD annotations)**

```
values metadata.annotations
  → Multus moves the fabric NIC (netdev + ULA address) into the pod netns at pod creation
  → enroot creates no new network namespace — the container process lives in the slurmd pod's netns
  → inside the container, ip -br link shows fabric0-7 directly
```

**Userspace: `rocm/pytorch` images carry ibverbs/rdma-core (verified in the POC); the sole exception is the ionic provider**

| Layer | Where | Who provides it |
|----|------|--------|
| `amdgpu` kernel driver | host | DO node image |
| GPU/RDMA device files + fabric NIC | worker pod | values (device plugin + Multus) |
| ROCm userspace | **container image** | built into `rocm/pytorch` |
| ibverbs/rdma-core | **container image** | built into `rocm/pytorch` (verified in the POC) |
| **ionic provider (`libionic1`)** | **container image** | ⚠️ **the one MI350X exception**: not in standard repos; must be installed into the training image layer, matched to the NIC firmware version; a missing install produces no error — NCCL **silently falls back to TCP** |

**per-job isolation**: NICs are pod-level (parallel jobs on the same node share all 8); GPUs have per-job isolation (gres `File=`, see 3.3). The `rdma/fabric*` request granularity is also pod-level.

**Verification commands (POC 7.2, all passing):**

``` bash
srun -p <partition> --container-image=<image> ibv_devinfo -l        # 8 HCAs
srun -p <partition> --container-image=<image> ls /dev/infiniband     # uverbs*
srun -p <partition> --container-image=<image> ip -br link           # fabric0-7 UP
```

<a id="cj3-3"></a>

### 3.3 The per-job GPU Isolation Propagation Chain

**One sentence:** gres.conf is Slurm's file — enroot does not read it. Isolation works by Slurm translating the allocation result into env vars; the ROCm userspace inside the container reads those env vars and filters.

```
gres.conf (NodeName=... Type=rocm File=/dev/dri/renderD128..184)
   │
   ▼  the only reader: Slurm
   │   accounting/scheduling + device selection by File= + translation of the result into env
   ▼
 job environment: CUDA_VISIBLE_DEVICES / ROCR_VISIBLE_DEVICES
   │
   ▼  pyxis / enroot: merely "start the container carrying the env" — they do not parse it
   ▼
 ROCm userspace (inside the container image): reads env → filters enumeration → torch sees only the allocated GPUs
```

| Component | Reads gres.conf? | What it does |
|------|---------------|----------|
| Slurm | **yes (the only reader)** | accounting, device allocation, translation into env |
| pyxis | no | forwards parameters, invokes enroot |
| enroot | no | filesystem + process + namespaces |
| ROCm | no | reads env and filters |

**The three-tier isolation model** (softest to hardest):

| Tier | Mechanism | Effective against root processes? |
|----|------|-------------------|
| ① **env filtering** (default state) | Slurm sets `CUDA_/ROCR_VISIBLE_DEVICES` | ❌ clearing the env bypasses it |
| ② **visibility pruning** | `ENROOT_RESTRICT_DEV=y` (minimal /dev) | ❌ root can bypass with mknod; **and, verified in the POC, unusable in the pod context** (the enroot device hook needs /dev/log, absent in the slurmd pod — container start fails) |
| ③ **cgroup device constraint** | `ConstrainDevices=yes` (kernel-level eBPF) | ✅ **the only hard path** |

**Production conclusion**: single-administrator/trusted users = the default env filtering suffices; **multi-user/untrusted scenarios = `ConstrainDevices=yes` is mandatory**.

---

<a id="cj4"></a>

## References

| Source | Link | Contents |
|------|------|------|
| Pyxis (NVIDIA, SPANK plugin) | https://github.com/NVIDIA/pyxis | parameter definitions, SPANK's three contexts, cache mechanism |
| Enroot (NVIDIA, daemonless runtime) | https://github.com/NVIDIA/enroot | three-step flow, `ENROOT_*` environment variable table, design decisions |
| AMD official guide: running ROCm containers with Enroot/Pyxis | https://instinct.docs.amd.com/projects/container-toolkit/en/latest/container-runtime/enroot-pyxis-installation.html | the gres recipe (`Type=rocm File=`), device-level isolation, the authoritative AMD-side endorsement |
| Slinky upstream pyxis documentation | https://github.com/SlinkyProject/slurm-operator/blob/main/docs/usage/pyxis.md | values configuration (plugstack.conf, pyxis images, privileged login) |

---

> **This document's role**: principles and design (concepts, mechanisms, comparisons). All hands-on steps, commands, and measured results are in `containerized-jobs-poc-en.md` (POC completed 2026-12-27, busbw 367/337 GiB/s).

[↑ Back to Table of Contents](#top)
