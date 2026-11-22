<a id="top"></a>

# 部署Slinky集群（medium：B300×8 / MI325X×8）

> 在 DigitalOcean Kubernetes（DOKS）上部署 Slinky（Slurm on Kubernetes，模式 A）的实操记录，medium 规格：8 卡 fabric 节点。章节按实施顺序：集群 → 共享存储（DO Spaces + rclone）→ 记账数据库（MariaDB）→ Slinky operator → 构建镜像 → CPU 集群（rx-slurm1）→ CPU 应用测试 → GPU 集群（rx-slurm2）→ GPU 应用测试。实施全部完成后的全貌见开头[部署总览](#overview)。
>
> 本文档只写实操（步骤、命令、实测结果）。概念和原理见 `concepts.md`，集成方式和选型见 `slurm-k8s.md`。YAML 在子目录 `medium/`。命令都在 nuc 上、本文档所在目录执行；**假定 nuc 已配置好一切**（`doctl`、`kubectl`、`Helm`、`rclone` 及 Spaces 凭据都在位），安装配置过程不写。文中"推断""未实测""未验证"的内容，是没有在本集群验证过的。

**与 basic 集群（`basic.md`，nyc2，H100×1 + MI325X×1）的差别一览：**

| | basic（nyc2） | medium（sfo2，本文档） |
|---|---------------|------------------------|
| GPU 节点 | 1×H100 单卡、1×MI325X 单卡 | 1×**B300×8**、1×**MI325X×8**，**fabric 机型**（带 RDMA 网卡，见 1.7） |
| 共享存储 | NFS（nyc2 VPC 内，静态 PV/PVC） | **DO Spaces + rclone**（sfo2 没有 NFS，见第 2 章） |
| 节点访问 | VPC 内网 | 公网 IP SSH（见 1.6） |
| 多卡通信 | 不可能（单卡） | 硬件基础在（`rdma/fabric*` 设备 + 1.8 网卡直通）|

## 目录

- **[部署总览](#overview)**
- **[1. 创建K8S集群](#c1)**
  - [1.1 集群规划](#c1-1)
  - [1.2 前置条件](#c1-2)
  - [1.3 创建集群](#c1-3)
  - [1.4 节点池增补：rs-power-cpu-pool](#c1-4)
  - [1.5 验证集群](#c1-5)
  - [1.6 节点SSH访问](#c1-6)
  - [1.7 GPU 与 RDMA 资源盘点](#c1-7)
  - [1.8 RDMA 网卡直通（Multus + NAD）](#c1-8)
  - [1.9 存储类](#c1-9)
  - [1.10 清理](#c1-10)
- **[2. 共享存储（DO Spaces + rclone，代替 NFS）](#c2)**
  - [2.1 方案](#c2-1)
  - [2.2 部署](#c2-2)
  - [2.3 验证](#c2-3)
  - [2.4 边界与注意事项](#c2-4)
  - [2.5 清理（需要时）](#c2-5)
  - [2.6 集群组件盘点：DOKS 自带与额外安装](#c2-6)
- **[3. 部署MariaDB（Slurm 记账数据库）](#c3)**
  - [3.1 部署与验证](#c3-1)
  - [3.2 多集群共享同一个 MariaDB](#c3-2)
  - [3.3 记账数据的生命周期（查看与清理）](#c3-3)
  - [3.4 本章安装的组件](#c3-4)
- **[4. 部署Slinky（operator 层）](#c4)**
  - [4.1 部署步骤](#c4-1)
  - [4.2 验证与组件盘点](#c4-2)
- **[5. 构建镜像（slurmd 与 login 变体）](#c5)**
  - [5.1 Dockerfile](#c5-1)
  - [5.2 构建与推送](#c5-2)
  - [5.3 验证](#c5-3)
  - [5.4 在集群里使用（一般原则）](#c5-4)
  - [5.5 当前版本](#c5-5)
- **[6. 部署CPU Slurm集群（rx-slurm1）](#c6)**
  - [6.1 方案](#c6-1)
  - [6.2 前置条件](#c6-2)
  - [6.3 部署步骤](#c6-3)
  - [6.4 验证结果](#c6-4)
  - [6.5 login 内的网络排障](#c6-5)
  - [6.6 worker 的两套名字](#c6-6)
  - [6.7 worker 由谁管理：NodeSet 直接持有 pod](#c6-7)
  - [6.8 清理（需要时）](#c6-8)
- **[7. rx-slurm1 应用测试：跨节点 AllReduce](#c7)**
  - [7.1 三个实验与总结论](#c7-1)
  - [7.2 PyTorch allReduce（torchrun vs 纯 srun）](#c7-2)
  - [7.3 MPI allReduce（mpi4py）](#c7-3)
  - [7.4 实验中踩的坑](#c7-4)
- **[8. 部署GPU Slurm集群（rx-slurm2）](#c8)**
  - [8.1 方案](#c8-1)
  - [8.2 前置条件](#c8-2)
  - [8.3 部署步骤](#c8-3)
  - [8.4 核对清单](#c8-4)
  - [8.5 清理（需要时）](#c8-5)
- **[9. rx-slurm2 应用测试：GPU AllReduce](#c9)**
  - [9.1 测试方案与结果](#c9-1)
  - [9.2 测试代码与提交脚本](#c9-2)
  - [9.3 实验中踩的坑](#c9-3)
- **[附录：实测命令输出](#appendix)**
---

<a id="overview"></a>

## 部署总览

全部实施于 2026-11-21/22 完成。四层基础设施（集群、存储、记账、operator）+ 两套 Slurm 集群（CPU/GPU）+ 两轮应用测试，各自成章；跨节点 RDMA 实验是唯一未做的下一步。本节是全集群的一页速览——删集群重建时按行对照重装，具体命令回各章。

**分层总表：**

| 层 | 内容 | 位置（ns） | 章节 | 状态 |
|----|------|-----------|------|------|
| K8S 集群 | DOKS `rs-sfo2-hybrid-solutions`：2 管理 CPU + 2 power CPU（污点预留）+ B300×8 + MI325X×8，共 6 节点；Multus + ip-preserving-host-device CNI + NAD×24、ssh-pubkey-installer、rclone-ds 已装 | `kube-system` 等 | 1、2 | ✅ |
| 共享存储 | DO Spaces `rs-hpc` → rclone mount → 各节点 `/mnt/ds` → Slurm `/shared` | `kube-system` | 2 | ✅ |
| 记账数据库 | mariadb-operator + 单实例 `mariadb-0`（11.8），两套 Slurm 集群共用 | `mariadb` | 3 | ✅ |
| Slinky operator | cert-manager + slurm-operator 1.2.4（webhook 证书链） | `cert-manager`、`slinky` | 4 | ✅ |
| 镜像 | Docker Hub `richardxgf/slurm`：`:cpu-v2`、`:login-cpu-v1`、`:b300-v1`、`:mi325x-v1` | — | 5 | ✅ |
| CPU 集群 `rx-slurm1` | 2 worker（power 池，4 核/12GiB 限），torch-cpu 栈 | `rx-slurm1` | 6 | ✅ |
| GPU 集群 `rx-slurm2` | b300-0 + mi325-0（GPU 8+RDMA 双层直通，CPU/MEM 不限），CUDA/ROCm 栈 | `rx-slurm2` | 8 | ✅ |

**入口（每次部署都变，用查询命令不用硬编码）：**

| 入口 | 当前值（2026-11-22） | 查询 |
|------|---------------------|------|
| rx-slurm1 login SSH（LB） | `138.197.237.54` | `kubectl -n rx-slurm1 get svc` |
| rx-slurm2 login SSH（LB） | `167.172.10.224` | `kubectl -n rx-slurm2 get svc` |
| 节点 SSH（公网 IP，重建会变） | 见 1.6 表 | `doctl compute droplet list` |
| 记账库 | `mariadb.mariadb.svc:3306`（FQDN 不变） | — |

**两轮测试的带宽结论（同一操作：allReduce）：**

| 环境 | 路径 | busbw | 章节 |
|------|------|-------|------|
| rx-slurm1 CPU 跨节点（4 核/pod 限） | Cilium overlay TCP | 0.20 GiB/s | 7 |
| rx-slurm2 CPU 跨节点 b300↔mi325（不限核） | 同一 overlay | 0.64 GiB/s | 9 |
| B300 8-GPU 单节点 | NVLink 域内 | 780 GiB/s | 9 |
| MI325X 8-GPU 单节点 | Infinity Fabric 域内 | 297 GiB/s | 9 |

**未完成 / 遗留：**

- **跨节点 RDMA（下一步）**：NCCL/RCCL 走 fabric 网卡（b300-0 ↔ mi325-0，RDMA 双层已就位：1.7 资源 + 1.8 直通 + 8.4 验证），做完回填本表并写第 10 章。
- **B300 节点 `fabric15` 网卡故障**（1.7）：可用 15/16；要么提工单换节点，要么实验期避开该轨。

**实测命令输出存档：** 全部原始输出（节点/pod 清单、两套 Slurm 视图与作业史、设备盘点、Helm 账本）见[附录](#appendix)，排障与集群重建后可直接 diff 对照。

---

<a id="c1"></a>

## 1. 创建K8S集群

**目标：** 用 DOKS 创建 Slinky 的底座：CPU 节点池承载管理组件，NVIDIA B300×8 和 AMD MI325X×8 两个 **fabric** GPU 节点池作为 Slurm 计算节点。集群于 2026-11-21 创建并验证。本章按操作顺序分四段：**创建与验证**（1.1-1.5）→ **节点访问**（1.6）→ **资源与扩展**（1.7-1.8）→ **收尾**（1.9 存储类、1.10 清理）。

<a id="c1-1"></a>

### 1.1 集群规划

| 项目 | 取值 |
|------|------|
| 集群名称 / ID | `rs-sfo2-hybrid-solutions` / `2af0f7c8-6e33-420d-b5e3-c678bf0e485e` |
| 区域 / VPC | `sfo2` / `default-sfo2`（`10.120.0.0/20`） |
| K8S 版本 | `1.36.6-do.0` |
| CPU 节点池 | `rs-cpu-pool`：2 × `s-4vcpu-16gb-320gb-intel`（管理面，创建时即有） |
| CPU 节点池（增补） | `rs-power-cpu-pool`：2 × `s-8vcpu-16gb-intel`，**预留为 Slurm CPU worker**，带污点（见 1.4） |
| NVIDIA 节点池 | `rs-b300x8-pool`：1 × `gpu-b300x8-2304gb-fabric-contracted`（8 × B300，2304GB，fabric） |
| AMD 节点池 | `rs-mi325x8-pool`：1 × `gpu-mi325x8-2048gb-fabric-contracted`（8 × MI325X，2048GB，fabric） |
| Pod / Service 子网 | `10.121.0.0/16` / `10.120.32.0/19` |
| 标签 | `rs-test` |
| 创建时间 | 2026-11-21 16:44 UTC |

与 basic 集群（`basic.md` 1.1）的差别：GPU 节点是 **8 卡 fabric 机型**（带 RDMA 网卡，见 1.7），不是单卡机型。

<a id="c1-2"></a>

### 1.2 前置条件

- nuc 已配置好一切：`doctl`（已 `doctl auth init` 认证）、`kubectl`、Helm、rclone（见文档开头）。
- 账号在 `sfo2` 有 GPU Droplet 配额（`gpu-b300x8-2304gb-fabric-contracted`、`gpu-mi325x8-2048gb-fabric-contracted`；fabric 机型可能需要合同配额，未核实）。

<a id="c1-3"></a>

### 1.3 创建集群

集群由用户创建，原始命令没有记录，下面是**根据实际参数还原的等效命令**：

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

**创建后必须手动下载 kubeconfig**（第二条命令）：把访问配置合并进 `~/.kube/config` 并切换当前上下文到 `do-sfo2-rs-sfo2-hybrid-solutions`；不执行的话 `kubectl` 仍指向别的集群。本环境已执行，`kubectl config current-context` 输出正确。

<a id="c1-4"></a>

### 1.4 节点池增补：rs-power-cpu-pool（预留 Slurm CPU worker）

与集群创建（1.3）是两个独立操作，同样于 2026-11-21 执行。

``` bash
doctl kubernetes cluster node-pool create rs-sfo2-hybrid-solutions \
  --name rs-power-cpu-pool --size s-8vcpu-16gb-intel --count 2
# 预留为 Slurm CPU worker（禁普通调度）：污点 + label
doctl kubernetes cluster node-pool update rs-sfo2-hybrid-solutions rs-power-cpu-pool \
  --taint "workload=slurm-cpu-worker:NoSchedule" --label "workload=slurm-cpu-worker"
```

实测：2 节点（`-3677pg`、`-3677pw`）Ready，污点和 label 生效。**预留语义：**

- 普通负载（无 toleration）不会调度上去；Slurm 管理组件也留在 `rs-cpu-pool`。
- **DOKS 缺省组件不受影响——设计保证**：系统 DaemonSet（cilium、CSI、do-node-agent、telemetry）全部 `tolerations: operator: Exists`，任何污点都不影响（实测节点 Ready、系统 pod 全 Running；doctl 原生提供 `--taint` 就是这个场景）。我们的 `rclone-ds`、`ssh-pubkey-installer` 也是 `operator: Exists`，自动覆盖新节点——CPU worker 正需要 `/mnt/ds` 和节点组件。
- **CPU NodeSet（rx-slurm1 的）：设计见 6.1**（2 副本，power 池）；GPU 集群的 CPU NodeSet 无（rx-slurm2 只有 GPU NodeSet）。`/shared` 挂载两类 NodeSet 相同。

<a id="c1-5"></a>

### 1.5 验证集群

``` bash
doctl kubernetes cluster list
kubectl config current-context        # do-sfo2-rs-sfo2-hybrid-solutions
kubectl get nodes -L doks.digitalocean.com/node-pool,node.kubernetes.io/instance-type
```

当前快照（2026-11-21，创建时 4 节点 + 1.4 增补 2 节点；节点系统：Debian 13 trixie、内核 6.12.113、containerd 2.3.6，内网都在 `10.120.0.x`）：

```
NAME                      STATUS   ROLES   AGE    VERSION   NODE-POOL          INSTANCE-TYPE
rs-cpu-pool-36cduc        Ready    <none>  168m   v1.36.6   rs-cpu-pool        s-4vcpu-16gb-320gb-intel
rs-cpu-pool-36cduu        Ready    <none>  168m   v1.36.6   rs-cpu-pool        s-4vcpu-16gb-320gb-intel
rs-power-cpu-pool-3677pg  Ready    <none>  10m    v1.36.6   rs-power-cpu-pool  s-8vcpu-16gb-intel
rs-power-cpu-pool-3677pw  Ready    <none>  10m    v1.36.6   rs-power-cpu-pool  s-8vcpu-16gb-intel
rs-b300x8-pool-36cdu7     Ready    <none>  156m   v1.36.6   rs-b300x8-pool     gpu-b300x8-2304gb-fabric-contracted
rs-mi325x8-pool-36cdum    Ready    <none>  165m   v1.36.6   rs-mi325x8-pool    gpu-mi325x8-2048gb-fabric-contracted
```

**每类节点的可调度资源**（`allocatable` 减去已分配才是真正可调度的；占用为 2026-11-21 实测，Slurm 卸载态——只有系统组件）：

| 节点 | CPU 可分配 | 内存可分配 | GPU | RDMA 网卡 | 当前占用 |
|------|-----------|-----------|-----|-----------|----------|
| `rs-cpu-pool-*` | 3.89 核 | 约 13.3GiB | — | — | cpu ~13%、mem ~10% |
| power CPU（`3677pg/pw`） | 7.88 核 | 约 13.3GiB | —（无） | — | cpu 612m（7%）、mem 590Mi（4%），全系统组件 |
| B300（`36cdu7`） | 223.34 核 | 约 3.36TiB | `nvidia.com/gpu: 8` | **15**（`fabric15` 故障，1.7） | cpu 822m（0%）、mem 822Mi（0%） |
| MI325X（`36cdum`） | 159.5 核 | 约 1.2TiB | `amd.com/gpu: 8` | 8 | cpu 822m（0%）、mem 822Mi（0%） |

要点：① GPU/RDMA 列在卸载态就是**全量**——第 8 章 values 的 `nvidia.com/gpu: 8`、`rdma/fabric*` 申请就从这些配额里扣；② 重装 Slurm 后，GPU 节点的占用会变成 worker pod 的 requests（220 核等），power 节点各加 4 核/12GiB。

``` bash
kubectl describe node rs-b300x8-pool-36cdu7 | sed -n '/Allocated resources/,/Events:/p'   # 占用
kubectl get nodes -o json | jq '.items[].status.allocatable'                              # 可分配
```

<a id="c1-6"></a>

### 1.6 节点SSH访问

集群建好后，第一步是打通节点访问——1.7 的 RDMA 实测、第 8 章的 GPU 工具链检查都要 SSH 进节点。应用 `~/work/access/ssh-key-installer.yaml`（DaemonSet `ssh-pubkey-installer`，`kube-system`，容忍全部污点，把公钥幂等写入每个节点 `/root/.ssh/authorized_keys`；2026-11-21 应用并验证）：

``` bash
kubectl apply -f ~/work/access/ssh-key-installer.yaml
kubectl -n kube-system rollout status daemonset/ssh-pubkey-installer --timeout=180s
```

每个节点都有**公网 IPv4**，直接 SSH（`~/.ssh/config` 的 `Host *` 已配置私钥和 root 用户；公钥导出在 `~/.ssh/pk.pub`）：

| 节点 | 公网 IP（2026-11-21） | 实测 |
|------|---------|------|
| `rs-cpu-pool-36cduc` | `138.68.242.22` | SSH 成功 |
| `rs-cpu-pool-36cduu` | `159.65.70.158` | SSH 成功 |
| `rs-power-cpu-pool-3677pg` | `157.230.171.227` | SSH 成功（增补节点，公钥由 DaemonSet 自动安装） |
| `rs-power-cpu-pool-3677pw` | `104.248.64.145` | SSH 成功（同上） |
| `rs-b300x8-pool-36cdu7` | `165.22.167.82` | SSH 成功；`nvidia-smi -L` 8 × B300 SXM6 AC，驱动 580.196.07 |
| `rs-mi325x8-pool-36cdum` | `157.245.236.3` | SSH 成功；宿主机有 `/dev/kfd`、`/dev/dri/`（8 卡）、`amdgpu` 已加载；**没有** rocm-smi（与 basic 集群相同，见 [concepts.md 第 11 条](concepts.md#gpu-userland)） |

> ① 节点重建/增补后公网 IP 会变，重查：`doctl compute droplet list` 或 `kubectl get nodes -o wide`；DaemonSet 自动覆盖新节点（power 节点实测零配置生效）。② 这个公钥 DaemonSet 与登录节点的 SSH（6.1 的 SSH overlay，LB + CM）是**两回事**：前者进节点（Droplet），后者进登录 pod。

<a id="c1-7"></a>

### 1.7 GPU 与 RDMA 资源盘点

**GPU：** 后续的 NodeSet 需要按下表设置 `nodeSelector` 和 `tolerations`：

| 节点池 | 标签 | 污点 |
|--------|------|------|
| rs-b300x8-pool | `doks.digitalocean.com/gpu-brand=nvidia`、`gpu-model=b300`、`image-variant=gpu-nvidia`、`nvidia.com/gpu=8` | `nvidia.com/gpu:NoSchedule` |
| rs-mi325x8-pool | `doks.digitalocean.com/gpu-brand=amd`、`gpu-model=mi325x`、`image-variant=gpu-amd`、`amd.com/gpu=8` | `amd.com/gpu:NoSchedule` |

``` bash
kubectl get nodes -o custom-columns='NAME:.metadata.name,NVIDIA:.status.allocatable.nvidia\.com/gpu,AMD:.status.allocatable.amd\.com/gpu'
```

实测：B300 `NVIDIA=8`，MI325X `AMD=8`（与 1.5 配额表一致）。

> 节点刚创建时 `allocatable` 里没有 GPU 资源，device plugin 注册后才出现（B300 节点约 12 分钟，比 basic 集群慢，属正常）；部署带 GPU 请求的 pod 之前要先确认。

**RDMA（fabric 网卡，SSH 到节点实测）：** 这是 fabric 机型与 basic 集群的关键差别，NCCL/RCCL 多卡通信的硬件基础：

| | B300 节点 | MI325X 节点 |
|---|-----------|-------------|
| RDMA 设备 | 20 个 `mlx5_*`：16 个 Ethernet（RoCE）VF（`mlx5_0-15`，每 GPU 2 个 VF；其中 1 个故障，见下）+ 4 个 **ConnectX-7 InfiniBand** 端口（`mlx5_16-19`，即 `ibp195s0f0-3`） | 8 个 `mlx5_*`（全部 Ethernet/RoCE VF，每 GPU 1 个），**没有** IB 端口 |
| `/dev/infiniband` | `uverbs0-19`、`umad0-19`、`issm16-19`、`rdma_cm` | `uverbs0-7`、`umad0-7`、`rdma_cm`（没有 issm，IB 特有） |
| 端口状态 | **15 个 RoCE ACTIVE**（`fabric0-14`）；第 16 个**故障**（见下）；4 个 IB 端口 DOWN（未接 IB 交换机或未配置，未核实） | 8 个全部 ACTIVE |
| 网卡（lspci） | 16 × ConnectX mlx5Gen VF（Ethernet）+ 1 × MT2910 **ConnectX-7**（4 端口 InfiniBand） | 8 × ConnectX mlx5Gen VF |
| K8S 暴露的资源 | `rdma/fabric0-15`，每个 allocatable 100——**`fabric15` 为 0（故障的那个）** | `rdma/fabric0-7`，每个 100 |
| 插件调度条件 | `nodeSelector: doks.digitalocean.com/is-gpu-fabric-connected=true`，特权容器 | 同左 |

**⚠️ B300 节点 fabric 网卡故障（2026-11-21 确认）：** 16 个 VF 中 1 个坏了——宿主机上它保留 PCI 名 `enp142s0f1`（未被改名为 `fabric15`）、状态 **DOWN**（连 LOWER_UP 都没有，链路完全不通，不是配置问题）；device plugin 据此报 `rdma/fabric15` allocatable=0；VRF 也只建了 15 个。**可用 15 个**。影响：B300 的 rail-optimized 拓扑缺一轨（某张 GPU 只剩 1 个可用 VF）；1.8 的 NAD `roce-net-fabric15-rail-optimized` 实际不可用。处理选项：向 DO 提工单换节点（会中断作业，见 basic.md 4.10 的自动修复讨论），或实验期避开 `fabric15`（NCCL 的 `NCCL_IB_HCA` 列表同样要避开）。

给 Slinky NodeSet 的 slurmd pod 申请 `rdma/fabric*` 资源即可把设备交给容器（接法参考上游 `docs/usage/sriov.md`，本章未验证）；网卡直通进 pod 的方案见 1.8。

<a id="c1-8"></a>

### 1.8 RDMA 网卡直通（Multus + NAD）

**目标：** 让 pod 除了缺省的 eth0（pod 网络）之外，再**直接持有 fabric RDMA 网卡**（netdev 连同它的 IPv6 ULA 地址和路由），NCCL/RCCL 走 RoCE 时才能用上节点上预配置的 rail 拓扑。与 1.7 的 `rdma/fabric*` 资源是**两种不同的机制**：device plugin 交出 `/dev/infiniband` 设备文件（RDMA verbs 直连），本节把**网卡接口本身**移进 pod（需要 IP 的 RoCE 通信）。

三个组件（文件在 `medium/`；**已于 2026-11-21 部署，安装级验证通过，pod 级应用未测试**）：

| 组件 | 内容 | 作用 |
|------|------|------|
| **Multus（thick 版）** | DaemonSet `kube-multus-ds`（上游部署清单） | CNI 元插件：读 pod 的 `k8s.v1.cni.cncf.io/networks` 注解，把 NAD 定义的附加网卡挂进 pod；同时创建 CRD `network-attachment-definitions` |
| **ip-preserving-host-device CNI** | DaemonSet `ip-preserving-host-device-cni`（`medium/ip-preserving-host-device-cni.yaml`，镜像 `ghcr.io/digitalocean-packages/ip-preserving-host-device:v1.0.0`，DO 的包） | 在每个节点安装 CNI 二进制：把宿主机网卡移入 pod 时**保留其 IPv6 ULA 地址和路由**。**只用于 Rail-Optimized**（B300 的 NAD 引用它）；Rail-Only（MI325X）用 `host-device`——它是**标准 CNI 插件，DOKS 节点自带**（实测 `/opt/cni/bin/` 里 24 个二进制就有它，无需额外安装），只移设备不保地址 |
| **NAD ×2 组** | `medium/network-attachments.yaml`（8 个）+ `medium/network-attachments-rail-optimized.yaml`（16 个） | 附加网卡的"菜单"：pod 注解按名选用 |

两组 NAD 对应两种 GPU 拓扑（1.7 实测的网卡数）：

| NAD 组 | 数量 | CNI 类型 | 对应节点 | 拓扑 |
|--------|------|----------|----------|------|
| `roce-net-fabric0..7` | 8 | `host-device`（**标准插件**，缺省） | MI325X（每 GPU 1 个 VF） | **Rail-Only**：8 卡 8 网卡 |
| `roce-net-fabric0..15-rail-optimized` | 16（**15 可用**，`fabric15` 故障见 1.7） | `ip-preserving-host-device`（**仅此组用**） | B300（每 GPU 2 个 VF） | **Rail-Optimized**：16 网卡，保留 ULA 地址/路由 |

``` bash
# 1. Multus（thick 版）
kubectl apply -f https://raw.githubusercontent.com/k8snetworkplumbingwg/multus-cni/master/deployments/multus-daemonset-thick.yml

# 2. ip-preserving-host-device CNI（把 RDMA 网卡移入 pod 并保留 IPv6 ULA 地址和路由）
kubectl apply -f medium/ip-preserving-host-device-cni.yaml

# 3. NAD：MI325x8，Rail-Only（8 个，host-device）
kubectl apply -f medium/network-attachments.yaml

# 4. NAD：B300x8，Rail-Optimized（16 个，ip-preserving-host-device）
kubectl apply -f medium/network-attachments-rail-optimized.yaml
```

安装验证（2026-11-21 实测）：

| 检查 | 结果 |
|------|------|
| DaemonSet `kube-multus-ds` | 6/6 Ready（全部节点） |
| DaemonSet `ip-preserving-host-device-cni` | 6/6 Ready（全部节点；`system-node-critical`、hostNetwork、容忍全部污点） |
| CRD `network-attachment-definitions.k8s.cni.cncf.io` | 已创建（Multus 创建） |
| NAD | **24 个**：`roce-net-fabric0..7`（8）+ `roce-net-fabric0..15-rail-optimized`（16） |

``` bash
kubectl -n kube-system get ds kube-multus-ds ip-preserving-host-device-cni
kubectl get network-attachment-definitions.k8s.cni.cncf.io
```

**pod 级应用（未测，将来做）：** pod 加注解 `k8s.v1.cni.cncf.io/networks: roce-net-fabric0-rail-optimized` + 落到对应 GPU 节点，容器里应多出 fabric 网卡（带 ULA 地址）；Slurm 侧将来在 values 的 podSpec 加 annotations——与 8.1 的 `rdma/fabric*` 资源申请**可以叠加**（设备文件 + 网卡接口都要）。NCCL 的 RoCE 走法待跨节点 RDMA 实验验证。

> **NAD 的命名空间与引用前缀：** 两组 NAD 都创建在 **`default`** 命名空间。Multus 注解不带前缀时只在 pod 自己的 ns 里找 NAD（解析规则见 [concepts.md 第 13 条](concepts.md#multus-ns)）——pod 不在 `default`（如 rx-slurm2 在自己的 ns）就必须写全 `default/roce-net-fabric0-rail-optimized`，否则 `FailedCreatePodSandBox: cannot find a network-attachment-definition`（rx-slurm2 部署实测的坑，处理记录见 8.4 ②）。

<a id="c1-9"></a>

### 1.9 存储类

| StorageClass | 回收策略 | 缺省 |
|--------------|----------|------|
| `do-block-storage` | Delete | 是（RWO） |
| `do-block-storage-retain` | Retain | 否 |
| `do-block-storage-xfs` / `-xfs-retain` | Delete / Retain | 否 |

**没有 RWX 存储类**——所以共享目录不能走 PV/PVC，用 DO Spaces + rclone（第 2 章）。集群创建时是干净的：只有 `default`、`kube-*` 命名空间，没有 PV/PVC（已核对）。

<a id="c1-10"></a>

### 1.10 清理

``` bash
doctl kubernetes cluster delete rs-sfo2-hybrid-solutions     # 删除集群及全部节点，不可恢复
```

（只缩掉 power 池：`doctl kubernetes cluster node-pool delete rs-sfo2-hybrid-solutions rs-power-cpu-pool`；调整节点数：`node-pool update --count`，见 basic.md 4.11 的扩缩容实验。）

[↑ 回到目录](#top)

---

<a id="c2"></a>

## 2. 共享存储（DO Spaces + rclone，代替 NFS）

**目标：** 给登录节点和计算节点一个共享的目录（脚本、数据、作业输出），Slurm 里挂为 `/shared`。**sfo2 没有 NFS 服务**（basic 集群的 NFS 在 nyc2 VPC，跨区域不可达），改用 **DO Spaces**（S3 兼容对象存储）+ rclone：DaemonSet 在每个节点上用 `rclone mount` 把 bucket 挂到节点 `/mnt/ds`，Slurm 的 pod 通过 hostPath 拿到。方案依据 `~/work/slurm/advanced-roce.md` 第 2 节（自建版：Droplet 直装 Slurm、非 K8S，同一 bucket），本章是它的 K8S 化。**已于 2026-11-21 按新设计（`kube-system` 命名空间）部署并验证。**部署完共享存储后，全集群的组件盘点见 2.6。

<a id="c2-1"></a>

### 2.1 方案

| 项目 | 取值 |
|------|------|
| 对象存储 | DO Spaces bucket `rs-hpc`（**sfo2**，与节点同城；现由本集群独用） |
| K8S 侧 | DaemonSet `rclone-ds`（命名空间 **`kube-system`**——集群基础设施，与 `ssh-pubkey-installer`、Multus 同级，避免随 `slurm` 命名空间被连带删除）：特权 pod 跑 `rclone mount`，hostPath `/mnt/ds` 用 **Bidirectional mountPropagation**，挂载对宿主机和后续 pod 可见；容忍全部污点覆盖 GPU 节点 |
| 凭据 | Spaces access/secret key 放在 Secret `rclone-config`（`kube-system`，与 DaemonSet 同命名空间）里，从 nuc 已配置好的 `~/.config/rclone/rclone.conf` 生成 |
| 挂载参数 | `--vfs-cache-mode=writes --vfs-write-back=1s --dir-cache-time=5s --umask=000 --file-perms=0755 --dir-perms=0775 --allow-other --allow-non-empty`（advanced-roce.md 的参数 + 两处 medium 改动：`--allow-other`——fuse 缺省只允许挂载者访问；**`--file-perms=0755`——保留执行位**，原 `--umask=022` 会把 exec 位剥掉导致 /shared 上无法直接跑二进制，第 7 章实验实测后于 2026-11-22 修复并验证：跨节点写入的脚本 `-rwxr-xr-x` 可直接 exec） |
| 数据传播 | pod 写 `/mnt/ds` → 本地 VFS 缓存 → 关闭文件 1 秒后上传 S3 → 其他节点目录缓存 5 秒内刷新，**合计约 2–6 秒**（实测 8 秒内） |
| Slurm 侧用法 | 各 Slurm 集群的 values 里 login/NodeSet 用 hostPath `/mnt/ds` 挂到 `/shared`，`mountPropagation: HostToContainer`（无需 PV/PVC） |

与NFS的区别：不是 POSIX 文件系统、没有跨机器文件锁（边界见 2.4）；好处是数据在对象存储里，独立于集群和区域。

<a id="c2-2"></a>

### 2.2 部署

文件在 `medium/`：`rclone-ds.yaml`（DaemonSet）、`rclone-test.yaml`（验证用的 3 个临时 pod，见 2.3）。

前置说明：**nuc 已配置好 rclone**（remote `ds`，安装配置记录在 `~/work/配置-rclone.md`）；**节点侧不需要安装**——DaemonSet 用官方镜像 `rclone/rclone:1.71.2`，二进制在镜像里；`fuse3` 也不用装（节点内核 fuse 内置、`/dev/fuse` 由 udev 建好，特权容器直接可用）。

**步骤 1：验收 nuc 的配置**

``` bash
rclone lsd ds:                     # 应列出 rs-hpc（凭据可用）
```

**步骤 2：Secret**（放 `kube-system`，与 DaemonSet 同命名空间；`slurm` 命名空间由第 3/5 章按需创建）

``` bash
kubectl -n kube-system create secret generic rclone-config --from-file=rclone.conf=$HOME/.config/rclone/rclone.conf
```

**步骤 3：DaemonSet**

``` bash
kubectl apply -f medium/rclone-ds.yaml
kubectl -n kube-system rollout status daemonset/rclone-ds --timeout=180s
```

实际结果：**6/6 Running**（每节点 1 个 pod：2×`rs-cpu-pool`、2×`rs-power-cpu-pool`、B300、MI325X；部署时是 4 节点 4/4，1.4 增补 power 池后 DaemonSet 自动覆盖新节点，零配置改动）。日志显示 `S3 bucket rs-hpc` 挂载就绪。要点：

- **`mountPropagation: Bidirectional`** 在 DaemonSet 侧必须：fuse 挂载发生在 pod 的 mount namespace，不配双向传播则 `/mnt/ds` 在宿主机和其他 pod 侧只是空目录；消费端（login/worker）用 `HostToContainer` 就够——它们自己不做挂载。三种取值的语义见 [concepts.md 第 6 条](concepts.md#mount-propagation)。
- **`--allow-other`** 必须加：后续访问 `/mnt/ds` 的 Slurm pod 不是挂载进程本身，fuse 缺省会拒绝其他进程。
- **资源 limits 1Gi 内存：** VFS 写缓存在本地缓冲待上传的文件（`--vfs-cache-mode writes`），大文件写入高峰时注意观察。

<a id="c2-3"></a>

### 2.3 验证

三类节点各起一个临时 pod（**`default` 命名空间**——测试 pod 不占用应用命名空间，且顺带验证 hostPath 跨命名空间可见；hostPath `/mnt/ds` + `HostToContainer` 传播），互相写读：

``` bash
kubectl apply -f medium/rclone-test.yaml
kubectl -n default wait --for=condition=Ready pod/ds-test-cpu pod/ds-test-nv pod/ds-test-amd --timeout=180s
kubectl -n default exec ds-test-cpu -- cat /mnt/ds/ds-test-cpu.txt /mnt/ds/ds-test-nv.txt /mnt/ds/ds-test-amd.txt
kubectl -n default exec ds-test-nv  -- cat /mnt/ds/ds-test-cpu.txt /mnt/ds/ds-test-amd.txt
kubectl -n default exec ds-test-amd -- cat /mnt/ds/ds-test-cpu.txt /mnt/ds/ds-test-nv.txt
# 清理
kubectl -n default exec ds-test-cpu -- rm -f /mnt/ds/ds-test-*.txt
kubectl delete -f medium/rclone-test.yaml
```

实际结果（2026-11-21）：3 个 pod 全部 Running（`default` 命名空间，落在 CPU、`rs-b300x8-pool-36cdu7`、`rs-mi325x8-pool-36cdum`）；三个节点写下的文件**互相可见、内容一致**，CPU pod 在写后 8 秒内看到全部 3 个文件；测试文件清理时踩了"删除异步"的坑（见 2.4），最终用 `rclone delete` 确认 bucket 只剩原有数据。

power 节点的补充验证（2026-11-21，增补节点池后）：不另起测试 pod，直接在 power 节点上的 rclone-ds pod 里写、CPU 节点的 rclone-ds pod 里读——写后 7 秒跨节点读到一致内容，删除后 bucket 确认清理。即 power 节点的挂载与传播同样正常。

<a id="c2-4"></a>

### 2.4 边界与注意事项

**这不是 POSIX 文件系统**（与 advanced-roce.md 2.3 末一致，K8S 下同样成立）：

- **没有跨机器文件锁：** 多节点并发写同一个文件会互相覆盖；约定"一个文件一个节点写"。Slurm 作业输出按 `%x-%j`（作业名-jobid）命名天然不冲突，但要避免把可执行程序、conda 环境等需要原子读写的东西放在 `/shared`。
- **写是异步的：** 写"完成"只代表进了本地 VFS 缓存，1 秒后才开始上传，读端最多再等约 5 秒目录缓存。作业在计算节点跑、登录节点在别处读输出时存在这个窗口；急需读时用 `rclone cat/sync` 走 remote 直连绕过。
- **删除同样是异步的（实测，2026-11-21）：** 通过挂载 `rm` 测试文件后**立刻**删除 pod（VFS 所在的容器一死，删除动作丢失），结果三个文件留在了 bucket，要用 `rclone delete` 补删。教训：**删除重要数据后要等几秒或用 `rclone ls` 确认**，不要马上销毁挂载它的 pod；清理测试数据用 `rclone delete ds:rs-hpc/<文件>` 直连最稳。
- **小读写每次都是 S3 请求：** 批量搬大数据用 `rclone copy/sync`（nuc 直连），不走挂载路径。
- **挂载点单点：** `rclone-ds` pod 死掉则该节点 `/shared` 不可用（DaemonSet 会重启它）；Spaces 服务不可用时同样表现为 I/O 挂起或报错。
- **属主：** 挂载参数 `--file-perms=0755 --umask=000`，写入的文件是 root:root **0755（带执行位）**；与 basic 集群 NFS 的 `nobody` 不同。Slurm 用户（uid 401）只读没问题，多用户写要另规划。
- **数据独立于集群：** 删集群、换集群，数据都在（bucket 不随集群的生死走）；确认无用的遗留目录可以清理。

<a id="c2-5"></a>

### 2.5 清理（需要时）

``` bash
kubectl -n kube-system delete ds rclone-ds
kubectl -n kube-system delete secret rclone-config
kubectl -n default delete pod ds-test-cpu ds-test-nv ds-test-amd 2>/dev/null   # 如有残留的测试 pod（在 default）
```

- bucket 里的数据不会删除（要清理用 `rclone delete ds:rs-hpc/<目录>`）。
- 节点上的 `/mnt/ds` 目录由 kubelet 创建，DaemonSet 删除后变成空目录，无害。

[↑ 回到目录](#top)

---

<a id="c2-6"></a>

### 2.6 集群组件盘点：DOKS 自带与额外安装

（放在本章末尾的原因：**额外安装的组件里最新的一员就是本章的 `rclone-ds`**——第 1 章装完基础设施、第 2 章装完共享存储之后，正好盘点一次全集群的组件清单。）

**DOKS 自带组件**（`kube-system`，2026-11-21 实测盘点，共 6 节点）：

| 组件 | 数量 | 作用 |
|------|------|------|
| cilium、csi-do-node、doks-telemetry-config-reloader | 各 6（每节点 1 个） | CNI；块存储 CSI；遥测配置 |
| do-node-agent | 4 | 节点监控代理（不在 GPU 节点跑） |
| hubble-relay、hubble-ui、coredns（2）、konnectivity-agent（2） | | 网络可观测、DNS、控制面到节点的隧道 |
| k8s-nvidia-device-plugin、amd-gpu-device-plugin | 各 1 | 分别在 B300 和 MI325X 节点，暴露 `nvidia.com/gpu: 8` / `amd.com/gpu: 8` |
| **rdma-shared-dp-ds** | **2** | **RDMA 共享设备插件，各 1 个在两个 GPU 节点（fabric 机型自带；basic 集群没有）** |
| DCGM exporter、AMD 指标 exporter | 各 1 | 分别在 B300 和 MI325X 节点，监控与遥测 |

**额外安装的组件**（本文档第 1、2 章部署的，均 `system-node-critical` 或容忍全部污点、覆盖全部节点；将来删集群重建后按对应小节重装）：

| 组件 | 来源 | 章节 | 状态 |
|------|------|------|------|
| `ssh-pubkey-installer`（DaemonSet，6 pod） | `~/work/access/ssh-key-installer.yaml` | 1.6 | 常驻 |
| `kube-multus-ds`（thick 版，6 pod）+ CRD `network-attachment-definitions` | 上游部署清单 | 1.8 | 常驻 |
| `ip-preserving-host-device-cni`（DaemonSet，6 pod） | `medium/ip-preserving-host-device-cni.yaml` | 1.8 | 常驻 |
| NAD ×24（`roce-net-fabric0..7` + `roce-net-fabric0..15-rail-optimized`） | `medium/network-attachments*.yaml` | 1.8 | 常驻（集群级对象） |
| `rclone-ds`（DaemonSet，6 pod）+ Secret `rclone-config` | `medium/rclone-ds.yaml` | 第 2 章 | **已部署**（`kube-system`） |

power 与 B300 节点的 pod 对照（2026-11-21 实测）：power 节点 6 个 pod（cilium、csi-do-node、do-node-agent、telemetry、ssh-pubkey-installer、rclone-ds——全 DaemonSet；rclone-ds 属 kube-system 命名空间）；B300 节点 8 个（多出 DCGM exporter〔3/3，替代 do-node-agent〕、NVIDIA device plugin、RDMA 插件 3 个 GPU/fabric 组件）；MI325X 的差异只在 GPU 组件换成 AMD 版。

``` bash
# 盘点命令
kubectl -n kube-system get ds
kubectl get network-attachment-definitions.k8s.cni.cncf.io
kubectl get pods -A --field-selector spec.nodeName=<节点名>     # 单节点 pod 清单
```

[↑ 回到目录](#top)

---

<a id="c3"></a>

## 3. 部署MariaDB（Slurm 记账数据库）

**目标：** 给 slurmdbd 提供记账后端（`sacct`、fairshare、QoS）。方案：mariadb-operator（26.10.2，`mariadb` 命名空间）+ 单实例 `MariaDB` CR（pod `mariadb-0`，镜像 11.8）——**数据库层（operator + 实例）整体住 `mariadb` 命名空间，不占任何 Slurm 集群的命名空间**。概念背景（为什么不放 NFS、StorageClass、TLS）见 [concepts.md 第 4、5、7 条](concepts.md#db-storage)。**已于 2026-11-21 按本章设计（`mariadb` ns）部署并验证。**

<a id="c3-1"></a>

### 3.1 部署与验证

配置要点：数据卷 10Gi `do-block-storage-retain`（Retain，防止误删 PVC 丢数据）；`myCnf` 调小 buffer（256M/64M，管理节点内存有限）；库名 `slurm_acct_db`、用户 `slurm`、Secret 名 `mariadb-password` 与 slurm chart 的 `accounting.storageConfig` 缺省值一致，各 Slurm 集群不用改。YAML：`medium/mariadb.yaml`（每字段有注释）、`medium/mariadb-test.yaml`（验证客户端）。

``` bash
# 1. operator（两个 release 的 Helm 账本都放 mariadb ns——operator 层完整集中，
#    卸载时不用再记"另一个在 default"。机制见命令块后的"Helm 记账机制"）
helm install mariadb-operator-crds mariadb-operator/mariadb-operator-crds --version 26.10.2 \
  --namespace mariadb --create-namespace
helm install mariadb-operator mariadb-operator/mariadb-operator --version 26.10.2 \
  --namespace mariadb
kubectl -n mariadb rollout status deploy --timeout=180s

# 2. 数据库实例
kubectl apply -f medium/mariadb.yaml
kubectl -n mariadb wait --for=condition=Ready pod/mariadb-0 --timeout=240s

# 3. 验证（临时客户端 pod，用完删）
kubectl apply -f medium/mariadb-test.yaml
kubectl -n mariadb logs mariadb-client-test          # pod Completed 后查看
kubectl delete -f medium/mariadb-test.yaml

# 4. 手工访问（需要时）
kubectl -n mariadb exec -it mariadb-0 -c mariadb -- sh -c 'mariadb -u root -p"$MARIADB_ROOT_PASSWORD"'
```

**Helm 记账机制：** 记账是 **Helm 单方面的私账**——每次 install/upgrade 都把那一次渲染出的**全部资源完整快照**写进一个普通 Secret（`sh.helm.release.v1.<release>.v<N>`），与 K8S 资源自身的 ns 归属是**两个不相干的维度**（资源作用域由种类决定，账本位置由安装时的 `--namespace` 决定）。完整原理见 [concepts.md 第 2 条](concepts.md#helm-releases)。本节的**决策**：两个 release 的账本都放 `mariadb` ns——operator 层完整集中，卸载时不用再记"另一个在 default"。

**账本实况：** 全集群 6 个 release 各一本账、rx-slurm2 的版本序列（REVISION 3 = 8.4 两轮修坑的 upgrade 痕迹）——原始输出见[附录](#appendix)。

因此对纯 CRD 的 release：

- `--namespace mariadb` 对 12 个 CRD **毫无影响**（CRD 集群级、无 ns 属性，全集群一份），只决定账本 Secret 住哪；
- 实际后果在**卸载**：Helm 按账本位置定位 release，`helm uninstall mariadb-operator-crds` 不带 `-n` 时用的是当前上下文的 ns，账本不在就报 not found——所以本节的清理命令都显式带 `-n mariadb`。

验证结果（2026-11-21 实测，`mariadb` ns）：

| 检查 | 结果 |
|------|------|
| operator | 3 个 pod（operator、cert-controller、webhook）Running |
| `MariaDB` CR | `READY=True`、`PRIMARY=mariadb-0` |
| pod `mariadb-0` | Running，版本 `11.8.9-MariaDB-ubu2404` |
| Service | `mariadb`（ClusterIP 10.120.47.31:3306，**IP 每次部署都会变，别硬编码**）、`mariadb-internal`（headless）；FQDN `mariadb.mariadb.svc` 即 Slurm 集群 values 里的 host——**用域名不用 IP** |
| PVC `storage-mariadb-0` | 10Gi Bound，`do-block-storage-retain` |
| 客户端验证 | `slurm` 用户经 Service 登录成功，看到 `slurm_acct_db`，建/插/查/删表成功 |
| `myCnf` 生效 | `innodb_buffer_pool_size=256M`、`innodb_log_file_size=64M`、`max_allowed_packet=256M` |

**注意事项：** TLS 启用但不强制（slurmdbd 不配 TLS 即可连上，详见 [concepts.md 第 7 条](concepts.md#mariadb-tls)）；单实例无备份无高可用；PVC 无 ownerReference（删 CR 不级联删卷）。

**清理（需要时）：**

``` bash
kubectl delete -f medium/mariadb.yaml              # 先删 CR，再卸 operator
helm uninstall mariadb-operator -n mariadb
helm uninstall mariadb-operator-crds -n mariadb
kubectl delete ns mariadb
# Retain 卷不随 PVC 删除：手动删 PV + DO 卷（doctl compute volume list，用 PVC 编号过滤）
```

<a id="c3-2"></a>

### 3.2 多集群共享同一个 MariaDB

slurmdbd 的原生设计：多套 Slurm 集群可以注册到同一个数据库、同一个库里。

**存储结构（MariaDB 实测）：**

| 层 | 内容 |
|----|------|
| 集群注册表 | 共享的 `cluster_table`：每个集群一行（`name`、`control_host/port`、`rpc_version`、`deleted`） |
| 每集群的表 | **表名带 `<ClusterName>_` 前缀**，每集群一套约 22 张（`rx-slurm1_job_table`、`..._assoc_table`、`..._usage_day_table` 等），**互不混放** |
| 全局表 | `user_table`、`qos_table`、`tres_table`、`acct_table` 等少量共享 |

**Slinky 下的形态（配合"每个 Slurm 集群自己的命名空间"的约定）：** 每套集群有自己的 slurmdbd pod，values 的 `accounting.storageConfig` 都指向本章这一个实例（host 用 **FQDN** `mariadb.mariadb.svc`，跨命名空间可解析；`database`/`username` 不变）。**将来创建 `rs-slurm-2` 等集群时照抄这段配置，只需 `clusterName` 唯一**，另有两个跨命名空间要点：

1. host 必须用 FQDN——短名只在本命名空间解析（values 已按 FQDN 写）；
2. `passwordKeyRef` 引用的 Secret **只能引用本命名空间的**——每个集群部署时要把密码 Secret 复制进自己的命名空间（见 6.2/8.2 前置条件）：`kubectl get secret mariadb-password -n mariadb -o yaml | kubectl apply -n <集群ns> -f -`。

**实测证据（上一批部署验证，机制不变）：** 多套集群共存时 `sacctmgr show cluster` 里多个 ClusterName 并存（卸载的集群记录保留、RPC=0），`sacct` 只查本集群的作业，`sreport` 可按集群统计。当前是全新空库，第一个 Slurm 集群部署后会出现第一行注册。这也是 **`clusterName` 必须唯一、operator webhook 禁止部署后修改的原因**（记账库的集群标识）。含义：多集群实验的记账天然按集群隔离、集中存放，本章的 MariaDB 一次部署受益所有集群。

<a id="c3-3"></a>

### 3.3 记账数据的生命周期（查看与清理）

**删除 Slurm 集群不会清理记账数据（实测）。** `helm uninstall` / 删 CR 只作用于 K8S 对象，slurmdbd 没有"集群注销"的调用——卸载后集群在 `sacctmgr` 里的记录还在（RPC=0 即死集群），作业历史、账户关联完整保留（连表带注册行都在）。这是**故意的保守设计**：记账的价值就在于"集群没了历史还在"。

**有活集群时（sacctmgr 走正规逻辑）：**

``` bash
# 查看所有历史集群（含已卸载的；RPC=0 即死集群）
sacctmgr show cluster                             # 或：kubectl -n <集群ns> exec <集群>-controller-0 -c slurmctld -- sacctmgr show cluster

# 清理（会连带删除该集群的注册行和它那一套 <ClusterName>_* 表，删前想清楚）
sacctmgr -i remove cluster <ClusterName>
sacctmgr show cluster                             # 验证
```

**命令的查询范围（三个命令不一样，容易混）：**

| 命令 | 范围 | 原因 |
|------|------|------|
| `sacctmgr show cluster` | **全部集群**（活 + 死，注册表全量） | 查的是共享的 `cluster_table`，没有"本集群"过滤的概念——任何一个活集群都能当"总台"查看全部集群的生死 |
| `sacct`（如 `sacct -X`） | **只查本集群**的作业 | 读的是本集群那套 `<ClusterName>_job_table`（3.2） |
| `sreport` | 默认本集群 | 可带参数查别的集群的统计 |

**所有集群都删除后：** `sacctmgr` 需要活的 Slurm 集群才能跑，集群全没了就直接查 MariaDB（数据反正都在，2026-11-21 实测可用）：

``` bash
# 历史集群清单：直接读注册表
kubectl -n mariadb exec mariadb-0 -c mariadb -- sh -c \
  'mariadb -u root -p"$MARIADB_ROOT_PASSWORD" slurm_acct_db \
   -e "SELECT name, control_host, control_port, rpc_version, deleted FROM cluster_table;"'

# 各集群的表（表名前缀即集群名）：残留的 <ClusterName>_* 套数 = 历史集群数
kubectl -n mariadb exec mariadb-0 -c mariadb -- sh -c \
  'mariadb -u root -p"$MARIADB_ROOT_PASSWORD" slurm_acct_db -e "SHOW TABLES;"' | sed 's/_.*//' | sort | uniq -c
```

纯 SQL 清理也可行（`DELETE FROM cluster_table WHERE name='<ClusterName>'` + `DROP TABLE` 该前缀的套表），但**更稳妥的做法是先临时装一套集群再用 `sacctmgr remove`**——让 slurmdbd 走它自己的正规清理逻辑，避免手工删漏关联表。

**整库重置（假设要重新部署 Slinky 和全部 Slurm 集群，从零开始）：** 一个命令把记账库清回初始态——drop + 重建库即可，**不需要逐个删集群**。slurmdbd 首次连接时会自动重建全部表（此前实测：新集群首启自动建 34 张），全局表（用户、QoS、TRES）也一并归零，与全新部署无异：

``` bash
kubectl -n mariadb exec mariadb-0 -c mariadb -- sh -c \
  'mariadb -u root -p"$MARIADB_ROOT_PASSWORD" \
   -e "DROP DATABASE IF EXISTS slurm_acct_db; CREATE DATABASE slurm_acct_db CHARACTER SET utf8;"'
# 之后部署/重装任何 Slurm 集群，slurmdbd 首次启动会自动建表并注册 ClusterName
```

选择原则：**只清理某个集群**用上面的 `sacctmgr remove cluster`（保留其他集群的历史）；**全部推倒重来**才用整库重置（所有集群的记账历史都消失，且要先卸载所有还活着的 Slurm 集群再执行，否则 slurmdbd 会按缓存重建表结构、新旧数据混淆）。

<a id="c3-4"></a>

### 3.4 本章安装的组件

本章部署后集群里多出来的对象（**全部记录在 `mariadb` 命名空间**——两个 Helm release、operator、实例、派生资源自成数据库层单元；CRD 本身是集群级的但 release 记账同 ns）：

| 组件 | 内容 | 说明 |
|------|------|------|
| Helm release `mariadb-operator-crds` | 12 个 CRD（`*.k8s.mariadb.com`：MariaDB、Backup、Database、User、Grant 等），Helm 账本在 `mariadb` ns（与 operator release 同住） | 集群级对象，卸载会删除所有 MariaDB 资源 |
| Helm release `mariadb-operator` | 3 个 Deployment：`mariadb-operator`、`-cert-controller`、`-webhook`（各 1 pod） | operator 监听 CR 创建/维护实例；**自带的 cert-controller 管自己的 webhook 证书，不依赖第 4 章的 cert-manager** |
| `MariaDB` CR `mariadb` | 手写的一份（`medium/mariadb.yaml`） | operator 据此展开下面的派生资源 |
| 派生工作负载 | StatefulSet `mariadb`（pod `mariadb-0`，单容器） | 数据库本体 |
| 派生存储 | PVC `storage-mariadb-0`（10Gi，Retain，**无 ownerReference**——删 CR 不级联删卷） | |
| 派生网络 | Service `mariadb`（ClusterIP 3306，客户端入口）、`mariadb-internal`（headless，pod 稳定 DNS） | |
| 派生配置 | ConfigMap `mariadb-config`（myCnf）、`-default`（operator 缺省参数）、`-tls`（启用 TLS 但不强制） | |
| 派生 Secret | `mariadb-root`（root 密码）、`mariadb-password`（**`slurm` 用户密码——每个 Slurm 集群部署时要复制进自己的 ns**，3.2）、`internal-mariadb`、TLS 证书组（CA/server/client，服务端证书约 90 天，operator 自动续期） | |
| 派生子 CR | `Database`（`slurm_acct_db`）、`User`（`slurm`）+ `Grant`、内置账号 | operator 把 CR 里的 database/username 展开成独立资源 |

``` bash
# 盘点命令（注意 kubectl get all 不显示 CM/Secret/PVC/CR，要明确列出）
kubectl -n mariadb get deploy,sts,pod,svc,pvc,cm,secret
kubectl -n mariadb get mariadb,database,user,grant        # CR 实例（mariadbs 的短名是 mdb）
kubectl api-resources --api-group=k8s.mariadb.com          # CRD 类型（12 个，带 KIND/短名/作用域）
helm list -A | grep mariadb
```

12 个 CRD 的分组与各自作用见 [concepts.md 第 8 条](concepts.md#mariadb-crds)；本章只用 `mariadbs` 及其派生的 `databases`/`users`/`grants`，备份类未配置。

清理见 3.1 末尾的命令（先删 CR、再卸 operator、最后卸 CRD；Retain 卷手动删）。

[↑ 回到目录](#top)

---

<a id="c4"></a>

## 4. 部署Slinky（operator 层：cert-manager + slurm-operator）

**目标：** 装 Slinky 的管理组件（不属于 Slurm 本身），为第 6、7 章动态创建集群做准备。**安装步骤与 [basic.md 4.4 步骤 1-4](basic.md#c4-4)完全相同**；原理见 [concepts.md 第 1、3 条](concepts.md#cert-manager)。**已于 2026-11-21 部署并验证。**

本章安装的三个组件（**CR = Custom Resource，自定义资源**：CRD 给 K8S API 增加新资源类型，CR 是该类型的一个具体对象，即你声明的"期望状态"，由 operator 负责变成实际资源；详见 [concepts.md 第 1 条](concepts.md#operator)）：

| 组件 | 位置 | 功能 |
|------|------|------|
| cert-manager | `cert-manager`，3 个 pod | 给 operator 的 admission webhook 签发并自动续期 HTTPS 证书。只在 API server 调用 webhook 这一步用到；与 Slurm 内部认证无关 |
| slurm-operator | `slinky` | 控制器：监听 `Controller`、`NodeSet`、`LoginSet`、`RestApi`、`Accounting` 等 CR，把"期望状态"变成实际的 pod/Service/PVC；还通过 Slurm REST API 读写集群状态（缩容前先 drain 节点、把节点状态写回 pod） |
| slurm-operator-webhook | `slinky` | API server 创建/修改 CR 时调用它做校验（如拒绝非法的 NodeSet）和补全，证书由 cert-manager 供给 |

<a id="c4-1"></a>

### 4.1 部署步骤

``` bash
# 1. slurm-operator 的命名空间（cert-manager 的 ns 由 helm --create-namespace 顺带创建）
kubectl create namespace slinky

# 2. cert-manager——operator webhook 的证书签发者
#    oci:// 直接从 registry 拉 chart，不用 helm repo add；ns 用上游默认的 cert-manager
#    （上游官方就是这个 ns，官方 kubectl 清单也硬编码它，跟着走成本最低）
#    --set crds.enabled=true：CRD 作为子 chart 随本 release 安装——单 release 模式（第 3 章
#    "Helm 记账机制"的对比：比 mariadb-operator 拆两个 release 干净，升级时 CRD 也跟着走）
helm install cert-manager oci://quay.io/jetstack/charts/cert-manager \
  --namespace cert-manager --create-namespace --set crds.enabled=true
kubectl -n cert-manager rollout status deploy --timeout=180s   # 3 个 Deployment 全部就绪再装 operator

# 3. slurm-operator——必须是先装好 cert-manager 且 pod 就绪（webhook 证书链依赖它，
#    否则安装会因找不到 Issuer/Certificate CRD 而失败）；crds.enabled=true 同上单 release；
#    --version 固定 1.2.4（与 slurm chart 版本配套，升级时两者一起看 UPGRADE.md）
helm install slurm-operator oci://ghcr.io/slinkyproject/charts/slurm-operator \
  --version 1.2.4 --set crds.enabled=true --namespace slinky
kubectl -n slinky rollout status deploy --timeout=180s
```

<a id="c4-2"></a>

### 4.2 验证与组件盘点

部署后集群里多出来的对象（每个基础设施层住自己的 ns，`helm list -A` 一眼看清全局；两组 CRD 的词汇表见 [concepts.md 第 9 条](concepts.md#certmanager-slinky-crds)）：

| 组件 | 位置 | 说明 |
|------|------|------|
| Helm release `cert-manager` | `cert-manager` ns：3 个 Deployment（`cert-manager`、`-cainjector`、`-webhook`，各 1 pod） | 证书签发与续期（与上游默认 ns 一致）；6 个 CRD（`*.cert-manager.io`） |
| Helm release `slurm-operator` | `slinky` ns：2 个 Deployment（`slurm-operator`、`slurm-operator-webhook`，各 1 pod） | 6 个 CRD（`*.slinky.slurm.net`）+ Validating/Mutating 两个 webhook 配置 |
| webhook 证书链 | `slinky` ns | cert-manager 为 operator 的 webhook 创建：2 个 Issuer + 2 个 Certificate（READY=True），`caBundle` 由 cainjector 注入 webhook 配置 |
| Secret | `slinky` ns：证书 ×2 + Helm 账本 ×2 | |

验证实测（2026-11-21）：

| 检查 | 命令 | 结果 |
|------|------|------|
| cert-manager pod | `kubectl -n cert-manager get pods` | 3 个全部 Running |
| operator pod | `kubectl -n slinky get pods` | 2 个全部 Running |
| CRD | `kubectl get crd \| grep -E "slinky\|cert-manager"` | 各 6 个 |
| webhook 证书 | `kubectl -n slinky get issuer,certificate` | 2 Issuer + 2 Certificate 全 READY=True |

至此 operator 层就绪，可以随时用 CR 描述并动态创建 Slurm 集群（第 6、7 章）。

``` bash
# 盘点
helm list -A
kubectl -n cert-manager get pods; kubectl -n slinky get pods,issuer,certificate,secret
kubectl get crd | grep -E "slinky|cert-manager"
```

[↑ 回到目录](#top)

---

<a id="c5"></a>

## 5. 构建镜像（slurmd 与 login 变体）

**目标：** 为集群定制镜像——`slurmd` 和 `login` 两个变体族，覆盖 CPU 与两种 GPU 底座。四个版本全部构建验证并推送：rx-slurm1（CPU）的 `:cpu-v2`、`:login-cpu-v1`；rx-slurm2（GPU）的 `:b300-v1`（PyTorch CUDA + RDMA 用户态）与 `:mi325x-v1`（ROCm，两镜像均在 GPU 节点上实测通过：GPU 可见、RDMA 网卡进容器、NCCL/RCCL allReduce 全通，2026-11-22）。构建方法与纪律全章通用。

**命名约定：** Docker Hub 单仓库 **`richardxgf/slurm`，变体名做标签**：

| 镜像 | 底座 | 用途 |
|------|------|------|
| `richardxgf/slurm:cpu-v2` | `ghcr.io/slinkyproject/slurmd:26.05-ubuntu26.04` | rx-slurm1 的 CPU NodeSet（values 引用版本 tag；滚动 tag `:cpu` 始终指向最新但不被引用） |
| `richardxgf/slurm:login-cpu-v1` | `ghcr.io/slinkyproject/login:26.05-ubuntu26.04` | rx-slurm1 的 login（同上，滚动 tag `:login-cpu`） |
| `richardxgf/slurm:b300-v1` | `ghcr.io/slinkyproject/slurmd:26.05-ubuntu26.04` | rx-slurm2 的 B300 worker（torch CUDA 轮子 + RDMA 用户态；滚动 tag `:b300`） |
| `richardxgf/slurm:mi325x-v1` | `ghcr.io/slinkyproject/slurmd:26.05-ubuntu26.04` | rx-slurm2 的 MI325X worker（torch ROCm 轮子 + RDMA 用户态；滚动 tag `:mi325x`） |

**构建纪律（三条）：** ① **以上游镜像为底座层叠**——不裸装 Slurm（operator 的启动脚本、动态注册参数都依赖底座）；② **Slurm 版本随底座绑死**（`26.05` 与 chart appVersion 一致，tag 里可见）；③ **PMIx/PRRTE/OpenMPI 用上游自带的，不重装**（避免与 srun 的 `--mpi=pmix_v5` 冲突）。

<a id="c5-1"></a>

### 5.1 Dockerfile

文件在 `medium/images/`：`Dockerfile.cpu`、`Dockerfile.login-cpu`、`Dockerfile.b300`（CUDA+RDMA 版，头注释含与 DO 官方配方的对照）、`Dockerfile.mi325x`（ROCm+RDMA 版）。要点：

| 项 | `Dockerfile.cpu` | `Dockerfile.login-cpu` |
|----|------------------|-------------------------|
| 层叠内容 | 排障工具（iproute2/curl/dnsutils）+ **pip + torch（CPU 轮子）+ numpy + mpi4py** + `build-essential libopenmpi-dev`（上游有 mpicc 包装器但没有 gcc/mpi.h——编译 MPI 程序必须补） | 排障全家桶（上游只有 ping，`ip`/`ss`/`curl`/`dig`/`nc` 都没有，实测确认）+ pip |
| 不装的东西 | CUDA/ROCm（CPU 集群用不到） | **torch**——计算都在 worker 跑，login 只做提交/开发调试 |
| PEP 668 | pip 要 `--break-system-packages`（Ubuntu 26.04） | 同 |
| 验证层 | 构建时 `import torch` fail-fast + `mpirun` 可执行检查 | `command -v ip curl dig pip3` 检查 |

torch 的 index 用 `--index-url .../whl/cpu` + `--extra-index-url pypi.org`（numpy 不在 torch 仓库）。

**两个 GPU Dockerfile**（`Dockerfile.b300` / `Dockerfile.mi325x`）彼此完全同构（同一底座 + pip torch + apt RDMA 用户态），头注释含与 DO 官方配方（docker/slurmd-cuda、docker/slurmd-rocm）的逐条对照。与 `:cpu-v2` 的差异：

| 项 | `Dockerfile.b300` | `Dockerfile.mi325x` |
|----|-------------------|---------------------|
| Python 栈 | torch **cu130 官方轮子**（自带 cudart + NCCL，无需 apt 装 CUDA 工具包）+ numpy + mpi4py | torch **rocm7.0 轮子**（自带 ROCm 运行时 + RCCL）；**必须单独 `--index-url` 装、不与 pypi 混装**——否则 pip 选最高版本号装成 CUDA 版 |
| RDMA 用户态 | `libibverbs-dev rdma-core ibverbs-utils infiniband-diags perftest`（ib_write_bw）——NCCL 走 IB verbs 传输的前提 | 同左（RCCL 认 `NCCL_` 前缀环境变量，API 兼容） |
| GPU 驱动/运行时 | 驱动在宿主机（DOKS 管，580.196.07），libcuda/nvidia-smi 由 NVIDIA 容器运行时注入，镜像不装 | AMD 侧**没有运行时注入机制**，ROCm 用户态全进镜像；`/dev/kfd`、`renderD*` 由 device plugin 交入 |
| 验证层 | torch arch list 含 Blackwell（sm_100/103——sm_103 与 sm_100 同主版本二进制兼容）+ `ibv_devinfo` 等可执行检查 | 版本含 `+rocm` 防装成 CUDA 版；arch list 依赖 HSA 探测 GPU、构建机无 AMD GPU 返回空——**gfx942 支持移到部署后验证**（8.4 实测 cap:(9,4)） |
| 暂不装 | Pyxis/Enroot/nsscache（多用户/容器作业的进阶件，需要时按官方配方补） | 同左；另 amd-smi/rocminfo（apt 源无 ubuntu 26.04 版装不进——torch.cuda 内部走 HSA 不依赖它们） |

<a id="c5-2"></a>

### 5.2 构建与推送

构建命令用**版本 tag**（5.4 原则 ②；首次 push 自动建仓）：

``` bash
# 构建（仓库根目录执行；迭代时 vN 递增——当前版本号见 5.5）
docker build -t richardxgf/slurm:cpu-v2        -f medium/images/Dockerfile.cpu       medium/images/
docker build -t richardxgf/slurm:login-cpu-v1  -f medium/images/Dockerfile.login-cpu medium/images/
docker build -t richardxgf/slurm:b300-v1       -f medium/images/Dockerfile.b300      medium/images/
docker build -t richardxgf/slurm:mi325x-v1     -f medium/images/Dockerfile.mi325x    medium/images/

# 推送
docker push richardxgf/slurm:cpu-v2
docker push richardxgf/slurm:login-cpu-v1
docker push richardxgf/slurm:b300-v1
docker push richardxgf/slurm:mi325x-v1

# （可选）同步滚动 tag，仅供 docker pull 验证"最新"——values 不引用
docker tag richardxgf/slurm:cpu-v2 richardxgf/slurm:cpu && docker push richardxgf/slurm:cpu
docker tag richardxgf/slurm:login-cpu-v1 richardxgf/slurm:login-cpu && docker push richardxgf/slurm:login-cpu
docker tag richardxgf/slurm:b300-v1   richardxgf/slurm:b300   && docker push richardxgf/slurm:b300
docker tag richardxgf/slurm:mi325x-v1 richardxgf/slurm:mi325x && docker push richardxgf/slurm:mi325x
```

推送结果（digest、内容）登记在 5.5 的版本表。

<a id="c5-3"></a>

### 5.3 验证

``` bash
# 本地验证（检查镜像内容用 --entrypoint——底座的 entrypoint 是 supervisord 常驻，直接 sh -c 会被吞）
docker run --rm --entrypoint sh richardxgf/slurm:cpu-v2 \
  -c 'python3 -c "import torch, numpy; print(torch.__version__, numpy.__version__)"; mpirun --allow-run-as-root hostname'
docker run --rm --entrypoint sh richardxgf/slurm:login-cpu-v1 -c 'command -v ip curl dig pip3'
```

实测结果：`torch 2.15.0+cpu` + `numpy 2.5.5` 导入正常、CPU 模式确认；`mpirun` 实际可执行（`--allow-run-as-root hostname` 通过）；login 工具齐全。

**两个实测发现：**

1. **numpy 缺失**：首轮只装 torch 时，torch 报 `Failed to initialize NumPy` 警告——torch CPU 轮子不带 numpy，Dockerfile 已补（这就是 `--extra-index-url pypi.org` 的原因）。
2. **上游镜像的 `mpirun --version` 瑕疵**：打印 help 报 `help-schizo-ompi.txt: No such file`——**底座镜像就有**（对比过原始 `slurmd:26.05` 确认），不是我们的构建引入的；实际执行（mpirun hostname）不受影响。已知瑕疵，不用处理。

<a id="c5-4"></a>

### 5.4 在集群里使用（一般原则）

自建镜像进集群的方式只有一条路：**values 里对应组件的 `image` 字段指向它**。两个原则：

**① 每个 NodeSet / LoginSet 各自一个 image 字段，互不影响。** 同一套 values 里，计算节点和登录节点可以用完全不同的镜像（不同软件栈、不同迭代节奏）——哪个组件要更新就只改哪一行。

**② 镜像的身份是 tag 字符串，不是内容。** Helm/operator 的变更检测、K8S 的调度决策都基于 values 里的字符串——**改 tag 才是"更新"，覆盖推送不触发任何变化**。因此用版本 tag（`:cpu-v2`、`:cpu-v3`…），滚动 tag（`:cpu`）只作"最新"的指针、不被 values 引用：

``` bash
# 迭代的标准三步（任何集群、任何组件通用）
docker build -t richardxgf/slurm:<变体>-v<N+1> -f <Dockerfile> <目录>
docker push richardxgf/slurm:<变体>-v<N+1>
# 改 values 里对应 image 的 tag: v<N> → v<N+1>，然后：
helm upgrade <release> oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace <ns> -f <values> [-f <overlay>...]
```

升级时 operator 的行为：镜像字符串变化 → pod 模板哈希变化 → **滚动重建**（先 drain 再替换，运行中的作业跑完才动）；Slurm 侧零变化（节点名、分区、记账不动）。回滚 = values 改回旧 tag 再 upgrade（或 `helm rollback`，连同其他配置一起回）。

**其他注意：** Docker Hub 匿名拉取有限额，多 worker 并发拉大镜像碰到限速时，values 的 podSpec 加 `imagePullSecrets`（Docker Hub token）或迁 DOCR；镜像越大拉取越慢，GPU 镜像（CUDA/ROCM 动辄数 GB）尤其要留意首个节点以外各节点的拉取时间。

<a id="c5-5"></a>

### 5.5 当前版本

| 镜像（values 引用的版本 tag） | digest | 内容 |
|------------------------------|--------|------|
| `richardxgf/slurm:cpu-v2` | `sha256:553cc0ef...` | 底座 slurmd 26.05 + 排障工具（iproute2/curl/dnsutils）+ **torch 2.15.0+cpu + numpy 2.5.5 + mpi4py** + `build-essential libopenmpi-dev`（mpicc 可编译） |
| `richardxgf/slurm:login-cpu-v1` | `sha256:10ce7fad...` | 底座 login 26.05 + 排障全家桶（ip/ss/curl/dig/nc）+ pip |
| `richardxgf/slurm:b300-v1` | `sha256:c90ade6f...` | 底座 slurmd 26.05 + RDMA 用户态全套 + **torch 2.15.0+cu132**（自带 cudart + NCCL 2.30.7）；11.7GB。**B300 节点实测**：8 GPU 可见（sm_103 二进制兼容确认）、8 fabric NIC + 8 HCA 进容器、NCCL 8-GPU allReduce **0.2 ms/iter = 5352 GiB/s** |
| `richardxgf/slurm:mi325x-v1` | `sha256:2dc6c096...` | 底座 slurmd 26.05 + RDMA 用户态全套 + **torch 2.10.0+rocm7.0**（自带 ROCm 运行时 + RCCL；arch 含 gfx942）；21.4GB。**MI325X 节点实测**：8 GPU 可见（capability 9.4 = gfx942 确认）、8 fabric NIC + 8 HCA 进容器、RCCL 8-GPU allReduce **27850 GiB/s**（InfinitiFabric） |

迭代时 **vN 递增**（`:cpu-v3`…）并同步更新此表；滚动 tag（`:cpu`、`:login-cpu`）始终指向最新构建，仅供 `docker pull` 验证，values 不引用（5.4 的原则 ②）。

[↑ 回到目录](#top)

---

<a id="c6"></a>

## 6. 部署CPU Slurm集群（rx-slurm1）

**目标：** 部署第一个 Slurm 集群——**纯 CPU**（power 池 2 节点各 1 个 worker；只用 power 池的原因见 7.4 ③），把第 4 章 operator 层的完整链路（values → CR → operator → pod → 动态注册 → 记账）走通一遍，为 GPU 集群（第 8 章）探路。命名约定（每集群一 ns）：release、clusterName、namespace 三者都叫 **`rx-slurm1`**。**已于 2026-11-22 部署并验证**（power-only 2 worker 设计，LB IP `138.197.237.54`，核对清单全过）。

<a id="c6-1"></a>

### 6.1 方案

values 在 **`medium/rx-slurm1/slurm-values.yaml`**（每段有注释），要点：

| 项 | 取值 | 说明 |
|----|------|------|
| clusterName | `rx-slurm1` | 记账库里的集群标识（与 release/ns 同名；必须唯一，3.2）；operator webhook 禁止部署后修改 |
| NodeSet | `cpu`：**2 副本**，每 pod 4 vCPU / 12GiB | **只用 power 池**（1.4 预留池：`nodeSelector: workload=slurm-cpu-worker` + toleration 该污点）；2 pod 2 节点天然一节点一个。Slurm 节点名 `cpu-0`、`cpu-1`，分区 `cpu` + 默认 `all` |
| 记账 | `accounting.storageConfig` → `mariadb.mariadb.svc` / `slurm_acct_db` / `slurm` | 第 3 章的共享数据库（FQDN 跨 ns 解析）；密码 Secret 见 6.2 前置 |
| `/shared` | hostPath `/mnt/ds` + `HostToContainer` | 第 2 章的共享存储，login 和 NodeSet 同样配置 |
| 访问 | **SSH + LB**（overlay `medium/rx-slurm1/slurm-values-ssh.yaml`：公钥 CM 挂 `authorized_keys2` + `LoadBalancer` + source-ranges）；`kubectl exec` 为管理员备用 | 机制与 8.1 完全相同（operator 占用 authorized_keys 路径、subPath、三层安全模型），只是 LoginSet 键名为 `rx-slurm1`、CM 用复制进本 ns 的 `slurm-ssh-keys` |
| 镜像 | **第 5 章自建**：`richardxgf/slurm:cpu-v2`（worker）/ `:login-cpu-v1`（login） | worker 带 torch-cpu+numpy+mpi4py+编译器（PMIx/OpenMPI 是底座自带的，7.3 的用法）；login 带排障工具+pip、不带 torch——计算在 worker 跑（5.1 的分工） |

<a id="c6-2"></a>

### 6.2 前置条件（一次性）

``` bash
# 前提：ns（helm install --create-namespace 会建，但复制 Secret/CM 需要它先在）
kubectl create namespace rx-slurm1

# ① 数据库密码 Secret"重建式"复制进本集群的 ns（passwordKeyRef 只能引用本 ns 的 Secret，3.2）
#    用 create --from-literal 而不是 get -o yaml | apply——后者会把源 ns 的
#    metadata（namespace/ownerReference）一起拷过来，有残留
kubectl -n rx-slurm1 create secret generic mariadb-password \
  --from-literal=password="$(kubectl -n mariadb get secret mariadb-password -o jsonpath='{.data.password}' | base64 -d)"

# ② 公钥 CM 同理重建（SSH overlay 的 authorized_keys2 挂载引用本 ns 的 CM）
kubectl -n rx-slurm1 create configmap slurm-ssh-keys \
  --from-file=authorized_keys=$HOME/.ssh/pk.pub
```

<a id="c6-3"></a>

### 6.3 部署步骤

``` bash
# 1) 离线渲染检查（基础 + SSH overlay 双 -f）
helm template rx-slurm1 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm1 \
  -f medium/rx-slurm1/slurm-values.yaml -f medium/rx-slurm1/slurm-values-ssh.yaml > /dev/null && echo render-ok

# 2) 安装（--create-namespace 顺带建 ns rx-slurm1）
helm install rx-slurm1 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm1 --create-namespace \
  -f medium/rx-slurm1/slurm-values.yaml -f medium/rx-slurm1/slurm-values-ssh.yaml

# 3) 等 worker 就绪（约 1-2 分钟）
kubectl -n rx-slurm1 wait --for=condition=Ready pod/rx-slurm1-worker-cpu-0 pod/rx-slurm1-worker-cpu-1 --timeout=300s

# 4) 等 LB 分配公网 IP（从 <pending> 变成 IP），然后 SSH 直进登录节点
kubectl -n rx-slurm1 get svc rx-slurm1-login-rx-slurm1
ssh root@<LB IP> 'hostname; sinfo'    # kubectl exec 为管理员备用入口

# ---------- 升级（values 变化时，如镜像迭代 cpu-v2 → cpu-v3、改副本数）----------
helm upgrade rx-slurm1 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm1 \
  -f medium/rx-slurm1/slurm-values.yaml -f medium/rx-slurm1/slurm-values-ssh.yaml
kubectl -n rx-slurm1 get pods -w      # worker 无 sts（6.7），直接看 operator 滚动：
                                      # 先 drain 再替换，运行中的作业跑完才动（concepts.md 第 15 条）

# ---------- 回滚（helm 按账本回上一个 release 版本，values 变化全部撤销）----------
helm history rx-slurm1 -n rx-slurm1              # 看 REVISION 序号（helm 的账本机制，3.1）
helm rollback rx-slurm1 <N-1> -n rx-slurm1       # 回到指定版本；operator 按旧 CR 重建 pod
# 注意：statesave PVC 不在 helm 管理内（无 ownerReference），回滚不影响它——
# controller 状态保留，作业队列/节点记录不丢
```

<a id="c6-4"></a>

### 6.4 验证结果（2026-11-22 实测）

| 检查 | 结果 |
|------|------|
| pod | 6 个全部 Running（controller 2/2、accounting、restapi、login、worker-cpu-0/1 各 2/2） |
| 落点分布 | cpu-0→power-pw、cpu-1→power-pg，各一个 power 节点（设计预期达成） |
| Slurm 视图 | `cpu-[0-1]` idle，分区 `cpu` + `all*`（默认）；Gres=(null) |
| 资源视图 | `CPUEfctv=4`；`RealMemory=15998`MB（宿主机 16GB vs pod 12Gi，内存超登记，[concepts.md 第 12 条](concepts.md#resources)——与预期一致） |
| 记账 | `sacctmgr show cluster`：**`rx-slurm1`** RPC=10.121.0.101:6817（空库首注册）；`sacct` 记录验证作业 |
| SSH 入口 | `ssh root@138.197.237.54` 直进登录节点；`/root/.ssh/` 两个 authorized_keys（operator 的 + 手动 CM 的） |
| 自定义镜像 | `srun` 在 worker 上 **torch 2.15.0+cpu 导入成功**（`:cpu-v2`） |
| 作业 | `srun -N2 hostname` 返回 cpu-0、cpu-1；验证作业 `sacct` 全 COMPLETED |
| `/shared` | login 写入 → 两个 worker 8 秒内读到（2.4 的异步边界）；exec 位修复后的首验 |
| PVC | `statesave-rx-slurm1-controller-0` 4Gi Bound |

> **controller 的块存储从哪来（values 未写 = chart 缺省）**：控制点是 values 的 `controller.persistence` 块，链路 values → `Controller` CR 的 `spec.persistence` → operator 造 controller StatefulSet 的 volumeClaimTemplates → PVC `statesave-<clusterName>-controller-0`。chart 缺省：`enabled=true`、`storage: 4Gi`、RWO、**`storageClassName: null` = 使用集群的 default StorageClass（本集群即 `do-block-storage`，Delete）**——想改 Retain 或扩容就在 values 里显式写 `storageClassName: do-block-storage-retain` / `storage: 8Gi`（改 storage 只影响新建 PVC，扩已有卷要手动 edit PVC）。卷内容是 slurmctld 的 `StateSaveLocation`（作业队列/节点状态快照）——6.3 回滚注记"controller 状态保留"的机制根源。

**运行态存档**（`medium/rx-slurm1/`，每次部署/升级后重新导出、可覆盖刷新）：

| 文件 | 内容 | 导出命令 |
|------|------|----------|
| `conf/slurm.conf`、`cgroup.conf`、`slurmdbd.conf` | operator 生成的 Slurm 配置（slurmdbd.conf 已剔除 `StoragePass`）；`gres.conf` **0 字节是真实状态**（CPU 集群无 GPU）。分析见 conf/ 文件内注释（逐行解释） | `kubectl -n rx-slurm1 exec rx-slurm1-controller-0 -c slurmctld -- cat /etc/slurm/slurm.conf` |
| `worker-nodeset.yaml` | NodeSet CR——worker 的"Deployment 等价物"（6.7），期望状态的实况 | `kubectl -n rx-slurm1 get nodeset rx-slurm1-worker-cpu -o yaml` |
| `worker-pod.yaml` | worker pod 运行态（落点、env 的 POD_CPUS/POD_MEMORY、两套名字 6.6 的实据） | `kubectl -n rx-slurm1 get pod rx-slurm1-worker-cpu-0 -o yaml` |

三层对照：values（人工维护的期望）→ NodeSet CR（chart 渲染 + operator 收到的最终形态）→ pod 运行态（实际落点与状态）——升级后逐层 diff 可看出 values 变化如何传导。YAML 内均注明"仅供查看，不要 apply"。

<a id="c6-5"></a>

### 6.5 login 内的网络排障（ping 实测）

一句话记法：**ping 只对 pod IP 有效，探 Service 要用 TCP**。

| 目标 | ping 结果 | 说明 |
|------|-----------|------|
| Service 的 ClusterIP | ❌ 100% loss，**正常现象** | ClusterIP 是虚拟 IP，只有 TCP/UDP 被转发到后端 pod，**ICMP 没有转发规则**（kube-proxy/Cilium 均如此）——不是故障，别当网络问题排查 |
| pod IP（直连） | ✅ ~2ms | 真实地址，pod-to-pod 全通 |
| worker 的 headless FQDN | ✅ | `cpu-0.slurm-workers-<release>.<ns>.svc` → 直接解析出 **pod IP**（headless 不给 VIP），所以 ping 通；注意 Service 名模式是 `slurm-workers-<release>`（slurm 在前） |

``` bash
# 排障套路：① DNS 先行 → ② TCP 探测 → ③ 只有直连 pod IP 时 ping 才有意义
getent hosts rx-slurm1-controller.rx-slurm1.svc          # Service 名 → VIP（ping 它不通是正常的）
getent hosts cpu-0.slurm-workers-rx-slurm1.rx-slurm1.svc # headless → pod IP（ping 通）
getent hosts mariadb.mariadb.svc                          # 跨 ns FQDN
curl -s -m3 http://rx-slurm1-controller.rx-slurm1.svc:6817 -o /dev/null -w "%{http_code}\n"   # 实测 200
nc -zv rx-slurm1-restapi.rx-slurm1.svc 6820               # TCP 探测（nc 在 :login-cpu 里）
```

**login 里解析其它 pod 的 IP（2026-11-22 实测，全部通）：**

``` bash
# worker：headless Service 逐 pod 解析（pod 名 = hostname）
getent hosts cpu-0.slurm-workers-rx-slurm1.rx-slurm1.svc    # → pod IP（headless 直返 pod IP）

# nuc 侧查任意 pod IP（或 login 里 sinfo 后对 IP 排障）
kubectl -n rx-slurm1 get pods -o wide                        # POD-IP 列
kubectl -n mariadb get pod mariadb-0 -o jsonpath='{.status.podIP}{"\n"}'

# 解析到 pod IP 后 ping 全通——pod IP 是真实地址，Cilium overlay 对 pod-to-pod
# 任何协议（含 ICMP、跨命名空间）都放行；注意 pod IP 随 pod 重建而变，
# 只用于临时排障，配置和脚本里永远用 Service 名/FQDN
```

> **`getent` 是什么：** "get entries"——查系统管理数据库（NSS）。`getent hosts <名字>` 走**和应用完全相同的解析链**（glibc → /etc/hosts → CoreDNS），输出的就是 ping/curl/slurmd 实际会用的答案；而 `nslookup`/`dig` 直问 DNS 服务器，绕过 `/etc/hosts` 和 search 域补全（K8S 里短名靠它），可能给出不一样的结果，且镜像里往往没装。排障第一问"这名字解析得出来吗"用它——**把"名字问题"和"网络问题"一刀切开**：getent ❌ → DNS/拼写/Service 存在性问题，不用 ping 了；getent ✅ → 下一步 curl/nc 测 TCP。它是 glibc 自带的，任何镜像里永远在。

<a id="c6-6"></a>

### 6.6 worker 的两套名字：pod 名与 Slurm 节点名（实测）

worker 的 pod 名和 Slurm 节点名**是独立构造的，但共用同一批原料**（NodeSet 键、序号、release）——所以节点名恰是 pod 名的"尾巴"，而不是从 pod 名派生：

```
NodeSet 键: cpu          序号: 0          release: rx-slurm1
   │
   ├── pod 名 = <release>-worker-<键>-<序号>   → rx-slurm1-worker-cpu-0
   │           （operator 直接造 pod，owner 就是 NodeSet CR——没有中间的
   │             K8S StatefulSet 对象，"StatefulSet 模式"只是编号语义，6.7）
   └── Slurm 节点名 = <键>-<序号>              → cpu-0
               （operator 显式设置 spec.hostname；slurmd 注册用它）
```

运行态 YAML 已存档：`medium/rx-slurm1/worker-pod.yaml`（`kubectl get pod ... -o yaml` 原样导出，仅供查看不要 apply——含 operator 管理的字段；看点：`metadata.name` vs `spec.hostname`、env 的 `POD_CPUS/POD_MEMORY`、nodeSelector `workload=slurm-cpu-worker`、toleration）。

rx-slurm1 的命名对照（当前 2 副本设计）：

| pod 名 | spec.hostname | Slurm 节点 |
|--------|---------------|-----------|
| rx-slurm1-worker-cpu-0 | cpu-0 | cpu-0 |
| rx-slurm1-worker-cpu-1 | cpu-1 | cpu-1 |

三个要点：① **序号同一个**——operator 按序号造 pod 名和 hostname，一一对应；② **互相不引用**——两条平行公式各吃原料，release 改名只影响 pod 名、节点名不动（6.7 的管理机制 + 6.6 的命名机制）；③ 排障换算口诀：**K8S 名 → 去掉 `<release>-worker-` 前缀 = Slurm 节点名**，反向加回。login 里 `getent hosts cpu-0.slurm-workers-rx-slurm1...` 能解析（6.5），靠的正是 `spec.hostname` + headless Service 这对搭档。

<a id="c6-7"></a>

### 6.7 worker 由谁管理：NodeSet 直接持有 pod（无 StatefulSet）

**worker pod 的 ownerReference 直接指向 NodeSet CR**——`rx-slurm1-worker-cpu-0..1` 归 `NodeSet/rx-slurm1-worker-cpu` 所有，命名空间里**没有**对应的 StatefulSet 对象（controller/accounting 才有 sts，worker 没有）。

两个容易误解的点澄清：

1. **"StatefulSet 模式"≠ StatefulSet 对象。** NodeSet 的 `scalingMode: StatefulSet` 只是**编号语义**——pod 名带序号、身份稳定、缩容从序号大的先删——这套行为 operator 自己实现，不借道 K8S StatefulSet 控制器。
2. **pod 的自愈也是 operator 干的。** 没有 sts 控制器负责重建——pod 被删后 operator 的控制循环发现副本缺失、直接造新的（（basic.md 4.11.4 的实测：约 45 秒恢复）走的就是这条路）。

**排查动作的对应变化**：worker 出问题别去找 sts——`kubectl -n rx-slurm1 get nodeset`（看副本/状态）+ `kubectl get pods`（看 pod）就是全部管理面；改副本数走 `kubectl scale nodeset/...`（CR 的 scale 子资源），不是 `scale sts`。

存档对照（`medium/rx-slurm1/`）：`worker-nodeset.yaml` = 期望状态（NodeSet CR，"Deployment 等价物"）；`worker-pod.yaml` = 运行态快照。9.1 资源全景表已按此修正。

<a id="c6-8"></a>

### 6.8 清理（需要时）

``` bash
helm uninstall rx-slurm1 -n rx-slurm1
kubectl -n rx-slurm1 delete pvc statesave-rx-slurm1-controller-0   # helm 不删，手动
kubectl delete ns rx-slurm1
# 记账数据保留在 MariaDB（cluster_table 里 rx-slurm1 一行 RPC=0），按 3.3 处理
```

[↑ 回到目录](#top)

---

<a id="c7"></a>

## 7. rx-slurm1 应用测试：跨节点 AllReduce

> 在 rx-slurm1（2×power worker）上做同一件事——**1 GiB float32 的 allReduce、跨 2 节点**——用三条分布式栈实现并对照带宽。全部 2026-11-22 实测；脚本、代码、输出在 `/shared/rx-slurm1-test/`（Spaces），同步回仓库 `medium/rx-slurm1-test/`。

<a id="c7-1"></a>

### 7.1 三个实验与总结论

| # | 实验 | 启动方式 | 结果 |
|---|------|----------|------|
| 1 | PyTorch allReduce | **torchrun**（c10d rendezvous，elastic agent） | 5163 ms/iter，0.19 GiB/s |
| 2 | PyTorch allReduce（与 1 同一代码） | **纯 srun**（torch 原生 `init_method=tcp://`，无 elastic agent） | 5117 ms/iter，**0.20 GiB/s** |
| 3 | MPI allReduce | **srun --mpi=pmix_v5** + mpi4py（OpenMPI） | 7786 ms/iter，0.13 GiB/s |

**总结论（三条）：**

1. **带宽瓶颈在网络不在框架**：torch 两种启动 ~0.2 GiB/s、mpi4py 0.13 GiB/s——都跑在 pod eth0 → Cilium TCP 上（virtio 网卡 + overlay），这个 ~0.2 GiB/s 就是当前 TCP 路径的量级；框架间 ±50% 的差异是 allreduce 算法/缓冲实现不同，不是本质。
2. **elastic agent（torchrun）不带来带宽开销**（5163 vs 5117 ms，噪声级）——它的价值是容错/重启语义；作业短且集群稳定时纯 srun 版更简单。
3. **这是 GPU 集群 RDMA 测试的基线**：将来 NCCL/RCCL 走 fabric 网卡（8 章）应比这快一个数量级以上，届时与本章数字直接对比。

**正确性验证方式统一**：种子含 rank（或初值 = rank+1），归约后两 rank 的 sample 值一致即通过（三实验全过）。

**运行方式**（从 nuc 进入 login 后）：

``` bash
# nuc 上：SSH 直进登录节点（LB IP 每次部署不同，kubectl -n rx-slurm1 get svc 查）
ssh root@<LB IP>

# login 上：三个实验的提交与查看（脚本已在 /shared/rx-slurm1-test/，若集群重装过则先同步上去）
cd /shared/rx-slurm1-test
sbatch ar_1g.sbatch        # 实验 1：torchrun 版     → 输出 ar-1g-<jobid>.out
sbatch ar_srun.sbatch      # 实验 2：纯 srun 版      → ar-srun-<jobid>.out
sbatch mpi_ar.sbatch       # 实验 3：mpi4py 版       → mpi-ar-<jobid>.out

# 观察
squeue                                    # 排队/运行状态（R=运行，PD=等资源）
tail -f /shared/rx-slurm1-test/ar-1g-*.out   # 实时看输出（等待约 8 秒传播后才可见）
sacct -X                                  # 记账（State 应 COMPLETED）

# 交互式单步跑（不用 sbatch，适合调试）
srun -N2 --ntasks-per-node=1 python3 /shared/rx-slurm1-test/allreduce_1g_srun.py
```

<a id="c7-2"></a>

### 7.2 实验 1+2：PyTorch allReduce（torchrun vs 纯 srun）

**代码**（`allreduce_1g.py` / `allreduce_1g_srun.py`，注释齐全）：每 rank 1 GiB float32，warmup 1 次 + 计时 5 次 `all_reduce`，打印 algbw/busbw（busbw = algbw × 2(N-1)/N，2 rank 时相等）。**两种启动方式的完整对照**（本质：谁把 N 个进程组织起来）：

| | torchrun 版 | 纯 srun 版 |
|---|-------------|------------|
| 中间人 | **torchrun（elastic agent）**——srun 先在每节点启动一个 torchrun，它再拉起本地 python | **没有中间人**——srun 直接拉起 python，一进程一 rank |
| rendezvous | torch 自己的 c10d（TCPStore，`--rdzv-backend=c10d --rdzv-endpoint=$HEAD:29511`） | torch 原生 `init_method="tcp://$MASTER_ADDR:$MASTER_PORT"`——`init_process_group` 直连 master |
| rank/world 来源 | torchrun 注入 `RANK`/`WORLD_SIZE` | srun 注入 `SLURM_PROCID`/`SLURM_NTASKS`；MASTER_ADDR 靠 sbatch `export` 传 |
| 启动命令 | `srun torchrun --nnodes=2 --nproc-per-node=1 ...` | `srun python3 ...`（**无需 --mpi 参数**，torch 不消费 PMIx） |
| 容错语义 | ✅ elastic：rank 崩了 agent 可重启/缩容（`--max-restarts`），支持动态加入 | ❌ 一个 rank 死整作业挂，重跑靠 Slurm `--requeue` |
| 适用 | 长训练、节点不稳、要 elastic 语义 | 短作业/benchmark，少一层依赖更简单 |

**提交脚本**（`ar_1g.sbatch` / `ar_srun.sbatch`，`-N2 --ntasks-per-node=1 --cpus-per-task=2 --mem=6G`）。纯 srun 版的关键一行：sbatch 里 `export MASTER_ADDR=$(scontrol show hostnames ... | head -n1)`——srun 继承导出环境，各 rank 都拿到。

实测（作业 7、12，cpu-0 + cpu-1）：两版带宽一致（0.19 / 0.20 GiB/s），sample 均 `61.1300`（正确性一致——同一种子策略）。**选择依据只剩"要不要容错"——带宽已被实测证明无差异。**

```
torchrun 版：sbatch → srun ─▶ torchrun(节点A) ─┐ c10d 集合 ┌─▶ python(rank0)
                          └─▶ torchrun(节点B) ─┘          └─▶ python(rank1)
纯 srun 版： sbatch → srun ─▶ python(rank0) ─┐ tcp:// 直连 master
                          └─▶ python(rank1) ─┘
```

本质：torchrun 是"随行的分布式管理器"（rendezvous、环境注入、容错全包）；纯 srun 版把这些手工做掉。**选择依据只剩"要不要容错"——带宽已被实测证明无差异。**

<a id="c7-3"></a>

### 7.3 实验 3：MPI allReduce（mpi4py，srun --mpi=pmix_v5）

**代码**（`mpi_allreduce_1g.py`）：numpy 缓冲区 + `MPI.IN_PLACE` 的 `Allreduce`（比 mpi4py 对象级 allreduce 快得多——后者每元素走 pickle）；初值 rank+1（SUM 后 3 → 6 → 12…倍增，sample 可精确验证：5 次后 96.0 ✓）。

**提交脚本**（`mpi_ar.sbatch`）：`srun --mpi=pmix_v5 python3 ...`——pmix_v5 是 srun 的 PMIx 插件，用底座自带的 PMIx/PRRTE 拉起 MPI 进程（比 mpirun-into-srun 的嵌套方式干净）。

实测（作业 9）：7786 ms/iter、0.13 GiB/s、两 rank sample 一致（96.0）——比 torch 慢 ~50%（实现差异，见 7.1 结论 1）。

<a id="c7-4"></a>

### 7.4 实验中踩的坑（实测记录）

**① 新目录的传播延迟（作业 5 失败，2.4 的最锐利案例）：** login 上 `mkdir + 写脚本` **立刻** sbatch，worker 的目录缓存还没见到新目录 → `No such file or directory` → torchrun rendezvous 连锁失败。**新目录的首次可见延迟最明显**——写完等约 8 秒，或先 `srun ls` 确认再提交。

**② 复杂脚本别经 SSH heredoc 写入（作业 11 失败）：** f-string 的引号转义被 shell 吃掉 → SyntaxError。正确做法：**本地写好 → `rclone copyto <本地> ds:rs-hpc/rx-slurm1-test/<文件>` 上传**（Spaces 即 /shared，顺便绕开坑 ①）。

**③ 配置层的三个坑（本轮实验前已处理，详见对应章节）：** 上游镜像缺编译器/头文件（→ `:cpu-v2` 已补，5.1）；单 tag 覆盖推送不触发滚动（→ 版本 tag 方案，5.4）；跨池 NodeSet 的 INVALID_REG（→ power-only 设计，6.1）。

**结果文件清单**（`medium/rx-slurm1-test/`，9 个文件）：3 个代码（注释齐全）+ 3 个 sbatch + 3 轮输出（含 2 次失败的完整日志——是坑 ①② 的实证）。

[↑ 回到目录](#top)

---

<a id="c8"></a>

## 8. 部署GPU Slurm集群（rx-slurm2）

**目标：** 部署 GPU Slurm 集群——B300×8 + MI325X×8 两个 GPU NodeSet，自定义镜像（第 5 章 `:b300-v1` / `:mi325x-v1`），**CPU/MEM 不限、GPU/RDMA 走 device plugin**，Multus 直通 fabric 网卡。命名约定（每集群一 ns）：release、clusterName、namespace 三者都叫 **`rx-slurm2`**。**已于 2026-11-22 部署并验证**（LB IP `167.172.10.224`，核对清单全过）。

与 rx-slurm1（第 6 章 CPU 集群）的差异：

| | rx-slurm1 | rx-slurm2（本章） |
|---|---|---|
| NodeSet | `cpu`×2（power 池） | `b300`×1 + `mi325`×1（GPU 池各一台） |
| 镜像 | `:cpu-v2` / `:login-cpu-v1` | **`:b300-v1`** / **`:mi325x-v1`** / `:login-cpu-v1` |
| CPU/MEM limits | 4 核 / 12GiB | **不设**——Slurm 看到宿主机全量（CPUEfctv=224/160、RealMemory=实际值） |
| GPU | 无 | `nvidia.com/gpu: 8` / `amd.com/gpu: 8` |
| RDMA | 无 | **Multus 注解直通 8 个 fabric 网卡**（NAD 由 1.8 部署） |
| gres.conf | 无 | 8 GPU 设备路径（1.7 实测） |

<a id="c8-1"></a>

### 8.1 方案

values 在 **`medium/rx-slurm2/slurm-values.yaml`**（每段有注释）+ SSH overlay `medium/rx-slurm2/slurm-values-ssh.yaml`。要点：

| 项 | 取值 | 说明 |
|----|------|------|
| clusterName | `rx-slurm2` | 记账库标识（与 release/ns 同名，3.2） |
| **B300 NodeSet** | 1 副本，镜像 `:b300-v1`，GPU `nvidia.com/gpu: 8` + **rdma/fabric 资源**（与 Multus 注解同号），**CPU/MEM 不设**，Multus 注解挂 8 个 `roce-net-fabric*-rail-optimized` NAD | Slurm 节点名 `b300-0`，分区 `b300`；全量资源 + **RDMA 双层**：资源=verbs 设备文件、注解=netdev+ULA |
| **MI325X NodeSet** | 1 副本，镜像 `:mi325x-v1`，GPU `amd.com/gpu: 8` + **rdma/fabric 资源**（同上双层），**CPU/MEM 不设**，Multus 注解挂 8 个 `roce-net-fabric*` NAD（rail-only） | Slurm 节点名 `mi325-0`，分区 `mi325` |
| gres.conf | B300: `/dev/nvidia0-7`；MI325X: `renderD128,136,...,184` | 1.7 实测的设备路径 |
| 记账 | `mariadb.mariadb.svc`（FQDN 跨 ns）+ Secret 复制 | 3.2 的共享数据库 |
| `/shared` | hostPath `/mnt/ds` | 第 2 章共享存储 |
| 访问 | SSH + LB overlay（`rx-slurm2` 专属）；`kubectl exec` 备用 | 机制同 6.1/7.1 |
| 登录镜像 | `:login-cpu-v1` | login 不需要 GPU |

**"CPU/MEM 不限"的含义**：这是"全量托管"模式——pod 不声明 CPU/MEM 的 requests/limits → operator 不传 `POD_CPUS/POD_MEMORY` → slurmd 直接探测宿主机 → **Slurm 的 `CPUEfctv` = 224/160（全量）、`RealMemory` = 3.4TB/1.2TB（真实值）**，节点内资源调度交给 Slurm 的 cgroup；rx-slurm1 的 4 核/12GiB 限则是"切片托管"模式。两种模式的取舍、独占前提（GPU 请求天然挡住普通 pod）、设备为什么仍走 K8S 申请，见 [concepts.md 第 12 条](concepts.md#resources)。

**rdma/fabric 资源 + Multus 注解 = RDMA 双层**（1.7/1.8 的两种机制，本章**必须同时使用**，test-server yaml 同构）：
- `rdma/fabric*` 资源申请 = 拿到 `/dev/infiniband/uverbs*` 设备文件（RDMA verbs 直连）
- Multus NAD 注解 = **把 fabric 网卡（netdev + ULA 地址）移进 pod**（RoCE 需要 IP）
- 两层都要——test-server（1.8 已验证）就是这么做的

<a id="c8-2"></a>

### 8.2 前置条件（一次性）

``` bash
kubectl create namespace rx-slurm2

# ① 数据库密码 Secret（passwordKeyRef 引用本 ns）
kubectl -n rx-slurm2 create secret generic mariadb-password \
  --from-literal=password="$(kubectl -n mariadb get secret mariadb-password -o jsonpath='{.data.password}' | base64 -d)"

# ② 公钥 CM（SSH overlay 的 authorized_keys2 挂载引用本 ns）
kubectl -n rx-slurm2 create configmap slurm-ssh-keys \
  --from-file=authorized_keys=$HOME/.ssh/pk.pub
```

<a id="c8-3"></a>

### 8.3 部署步骤

``` bash
# 1) 离线渲染检查
helm template rx-slurm2 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm2 \
  -f medium/rx-slurm2/slurm-values.yaml -f medium/rx-slurm2/slurm-values-ssh.yaml > /dev/null && echo render-ok

# 2) 安装
helm install rx-slurm2 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm2 --create-namespace \
  -f medium/rx-slurm2/slurm-values.yaml -f medium/rx-slurm2/slurm-values-ssh.yaml

# 3) 等 worker 就绪（GPU 镜像大，拉取可能要几分钟）
kubectl -n rx-slurm2 wait --for=condition=Ready \
  pod/rx-slurm2-worker-b300-0 pod/rx-slurm2-worker-mi325-0 --timeout=600s

# 4) 等 LB IP → SSH
kubectl -n rx-slurm2 get svc rx-slurm2-login-rx-slurm2
ssh root@<LB IP> 'hostname; sinfo'

# 升级（values 变化时）：
helm upgrade rx-slurm2 oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace rx-slurm2 \
  -f medium/rx-slurm2/slurm-values.yaml -f medium/rx-slurm2/slurm-values-ssh.yaml

# 回滚：
helm history rx-slurm2 -n rx-slurm2
helm rollback rx-slurm2 <N-1> -n rx-slurm2
```

<a id="c8-4"></a>

### 8.4 验证结果（2026-11-22 实测）

| 检查 | B300 | MI325X |
|------|------|--------|
| pod | `rx-slurm2-worker-b300-0` 2/2 Running | `rx-slurm2-worker-mi325-0` 2/2 Running |
| Slurm 视图 | `b300-0` idle、`Gres=gpu:b300:8` | `mi325-0` idle、`Gres=gpu:mi325x:8`；分区 `b300`、`mi325`、`all*`（默认） |
| **CPU/MEM 全量** | `CPUEfctv=224`、`RealMemory=3612499`MB（宿主机全量，**无超登记**） | `CPUEfctv=160`、`RealMemory=1290086`MB |
| GPU | `nvidia-smi -L` **8 张 B300**；torch `cuda:True, devices:8` | torch `cuda:True, devices:8, cap:(9,4)`=gfx942 |
| **fabric NIC** | **8 个 UP**（fabric0/2/4/6/8/10/12/14 rail-optimized） | **8 个 UP**（fabric0-7 rail-only） |
| **RDMA verbs** | `ibv_devinfo -l` **20 个 HCAs**、`/dev/infiniband/uverbs*` 20 个 | **8 个 HCAs**、uverbs 8 个 |
| `/shared` | login 写入 → 两节点 8 秒内读到（2.4 边界） | |
| 记账 | `sacctmgr`：**`rx-slurm2`** RPC=10.121.0.139（与 rx-slurm1 **共存**，3.2 的多集群共享） | |
| SSH | `ssh root@167.172.10.224` 直进登录节点 | |
| PVC | `statesave-rx-slurm2-controller-0` 4Gi Bound | |

**运行态存档**（`medium/rx-slurm2/`，重装后可覆盖刷新）：

| 文件 | 内容 | 导出命令 |
|------|------|----------|
| `conf/`（slurm.conf 1101c + gres.conf 358c + cgroup.conf + slurmdbd.conf） | operator 生成的 Slurm 配置（slurmdbd.conf 剔除了 StoragePass） | `kubectl exec rx-slurm2-controller-0 -c slurmctld -- cat /etc/slurm/...` |
| `worker-b300-nodeset.yaml`（127 行） | B300 NodeSet CR——含 Multus NAD 注解（带 ns 前缀）、rdma/fabric 资源、GPU 请求 | `kubectl get nodeset rx-slurm2-worker-b300 -o yaml` |
| `worker-b300-pod.yaml`（656 行） | B300 worker 运行态——含 fabric NIC 挂载、RDMA 设备、env | `kubectl get pod rx-slurm2-worker-b300-0 -o yaml` |
| `worker-mi325-nodeset.yaml`（123 行） | MI325X NodeSet CR（同 B300 结构，rail-only NAD + amd.com/gpu） | `kubectl get nodeset rx-slurm2-worker-mi325 -o yaml` |
| `worker-mi325-pod.yaml`（630 行） | MI325X worker 运行态 | `kubectl get pod rx-slurm2-worker-mi325-0 -o yaml` |

与 `medium/rx-slurm1/conf/`（CPU 集群）对照可看出不同集群的 slurm.conf 差异（clusterName、NodeSet 定义）。

**进入 GPU worker 调试**：

``` bash
kubectl -n rx-slurm2 exec -it rx-slurm2-worker-b300-0  -c slurmd -- bash   # B300（NVIDIA）
kubectl -n rx-slurm2 exec -it rx-slurm2-worker-mi325-0  -c slurmd -- bash   # MI325X（AMD）
```

进去后是完整的 GPU 环境（8 卡 + fabric 网卡 + RDMA 设备 + torch），可直接跑 `nvidia-smi -L` / `ibv_devinfo` / `python3 -c "import torch; ..."`。`-c slurmd` 别省——pod 里有 slurmd + logfile 两个容器。

**部署中踩的坑（两个，values 注释已记录）：**

1. **Multus 注解放错字段**：第一版放 `podSpec.annotations`——chart 的 `podSpec` 只带 spec，`metadata`（annotations 的家）是**平级字段** `nodesets.b300.metadata.annotations`（源码核对 `nodeset-cr.yaml` 第 11/18 行：`$metadata` 和 `$podSpec` 分别渲染 pod template 的 metadata/spec）。
2. **NAD 的 ns 前缀**：NAD 部署在 `default` ns，pod 在 `rx-slurm2` ns——Multus 注解不写前缀时在 **pod 自己的 ns** 里找 NAD → `FailedCreatePodSandBox: cannot find a network-attachment-definition`。修正：注解里写 `default/roce-net-fabric0-rail-optimized` 格式。**这是"每集群一 ns"约定的第一个跨 ns 代价**——test-server 在 default 所以不用前缀，rx-slurm2 必须。

<a id="c8-5"></a>

### 8.5 清理（需要时）

``` bash
helm uninstall rx-slurm2 -n rx-slurm2
kubectl -n rx-slurm2 delete pvc statesave-rx-slurm2-controller-0
kubectl delete ns rx-slurm2
# 记账数据保留（cluster_table 里 rx-slurm2 RPC=0），按 3.3 处理
```

[↑ 回到目录](#top)

---

<a id="c9"></a>

## 9. rx-slurm2 应用测试：GPU AllReduce

> 在 rx-slurm2 的 GPU 节点上跑 **NCCL/RCCL AllReduce**，与第 7 章（CPU 集群的 pod TCP ~0.2 GiB/s）对照。脚本/代码/输出在 `/shared/rx-slurm2-test/`，同步回仓库 `medium/rx-slurm2-test/`。

<a id="c9-1"></a>

### 9.1 测试方案与结果

| # | 测试 | 节点 | GPU | per-rank 张量 | 启动 | 结果 |
|---|------|------|-----|--------------|------|------|
| 1 | **B300 8-GPU NVLink AllReduce** | b300-0 | B300×8 | **16 GiB** float32 | sbatch + mp.spawn（NCCL） | **445.73** algbw / **780.02 GiB/s** busbw（35.9 ms/iter） |
| 2 | **MI325X 8-GPU IF AllReduce** | mi325-0 | MI325X×8 | **16 GiB** float32 | sbatch + mp.spawn（RCCL） | **169.95** algbw / **297.41 GiB/s** busbw（94.1 ms/iter） |
| 3 | **跨节点 CPU TCP AllReduce** | b300-0 + mi325-0 | CPU-only（--gres=gpu:0） | **1 GiB** float32 | sbatch + srun（gloo/eth0） | **0.64 GiB/s** busbw（1573.7 ms/iter） |

**与第 7 章的对照（同一操作，不同底座）：**

| 环境 | 底座 | busbw |
|------|------|-------|
| 第 7 章 rx-slurm1 CPU（2 节点 pod TCP，4 核/pod 限） | Cilium overlay | 0.20 GiB/s |
| **第 9 章 rx-slurm2 CPU**（跨节点 b300↔mi325，**不限核数**） | Cilium overlay（同一网络路径） | **0.64 GiB/s** |
| **第 9 章 B300 8-GPU**（NCCL/NVLink） | NVLink 域内 | **780.02 GiB/s** |
| **第 9 章 MI325X 8-GPU**（RCCL/Infinity Fabric） | IF 域内 | **297.41 GiB/s** |
| GPU vs CPU TCP 加速比 | — | **~460×（MI325X IF）/ ~1220×（B300 NVLink）** |

**总结论（三条）：**

1. **GPU 域内通信（NVLink / IF）比 CPU TCP 快 460-1200 倍**——7.1 结论 3 立的"RDMA 是下一个台阶"在本章接住了一半：域内 fast interconnect 已实测验证；跨节点 fabric RDMA（NCCL/RCCL 走 Multus 直通的网卡，b300-0 ↔ mi325-0）仍是下一步。
2. **B300 的 NVLink 比 MI325X 的 IF 快 2.6×**（同为 8 卡域内 allReduce，硬件差异）。
3. **gloo 的实现也是 TCP 瓶颈之一**：rx-slurm2 的跨节点 TCP（0.64 GiB/s）比 rx-slurm1（0.20 GiB/s）**快 3.2×**——同一 Cilium overlay、同一 gloo 协议、同一 1 GiB 张量，差异来自 **CPU 核数**（rx-slurm2 不限=224 核/160 核 vs rx-slurm1 限 4 核/pod；gloo 的 allreduce 是多线程的，核多带宽高）。网络不是唯一的 TCP 瓶颈——**实现也是**。

**正确性验证方式**：实验 3 与第 7 章统一（初值 rank+1，SUM 后两 rank 的 sample 一致即通过——实测均 `96.0` ✓）；实验 1/2 的 16 GiB 大张量不打印 sample，以 5 次 allReduce 无异常 + `8-GPU OK` 收尾为验证（NCCL/RCCL 出错或 hang 都到不了这一行）。

**运行方式**（从 nuc 进入 login 后）：

``` bash
# nuc 上：SSH 直进 rx-slurm2 的登录节点（LB IP 每次部署不同）
ssh root@<LB IP>          # kubectl -n rx-slurm2 get svc 查

# login 上：三个实验的提交与查看（脚本已在 /shared/rx-slurm2-test/）
cd /shared/rx-slurm2-test
sbatch b300_ar_16g.sbatch      # 实验 1：B300 NVLink   → b300-ar-<jobid>.out
sbatch mi325_ar_16g.sbatch     # 实验 2：MI325X IF    → mi325-ar-<jobid>.out
sbatch rx2_cpu_tcp.sbatch      # 实验 3：CPU TCP 跨节点 → cpu-tcp-ar-<jobid>.out

# 观察
squeue                                       # 排队/运行状态
tail -f /shared/rx-slurm2-test/b300-ar-*.out    # 实时看输出（等约 8 秒传播）
sacct -X                                     # 记账

# 交互式单步跑（调试）
srun -p b300 -N1 --gres=gpu:8 python3 /shared/rx-slurm2-test/b300_ar_16g.py   # 需 export MASTER_ADDR

# 进入 GPU worker 调试
kubectl -n rx-slurm2 exec -it rx-slurm2-worker-b300-0  -c slurmd -- bash   # B300
kubectl -n rx-slurm2 exec -it rx-slurm2-worker-mi325-0  -c slurmd -- bash   # MI325X
```

<a id="c9-2"></a>

### 9.2 测试代码与提交脚本

**代码 ×3**（注释齐全），同一套骨架：初值 rank+1、warmup 1 次 + 计时 5 次 `all_reduce`、打印 algbw/busbw（busbw = algbw × 2(N-1)/N）。三者的差异在张量、后端和进程组织：

| | 实验 1 `b300_ar_16g.py` | 实验 2 `mi325_ar_16g.py` | 实验 3 `rx2_cpu_tcp_1g.py` |
|---|---|---|---|
| 张量 | 每 rank 16 GiB float32，`device="cuda"` | 同左 | 每 rank 1 GiB float32（CPU 张量） |
| 后端 | `"nccl"` → NVLink 域内 | 同写 `"nccl"`——**RCCL 接受 nccl 后端名**（torch+rocm 把 NCCL 调用映射到 RCCL），实际走 IF | `"gloo"` → pod eth0 TCP |
| 进程组织 | `mp.spawn` fork 8 个子进程（每 GPU 一个），`env://` 协议 | 同左 | **不用 mp.spawn**——srun 每节点拉起 1 个进程，rank 取 `SLURM_PROCID`（跨节点时进程交给 Slurm 管，与 7.2 纯 srun 版同构） |
| sample 打印 | 无（大张量，`OK` 收尾即验证） | 同左 | 有（`96.0` ✓，两 rank 一致） |

**提交脚本 ×3**——关键行对照（完整文件在 `medium/rx-slurm2-test/`）：

``` bash
# 实验 1/2（单节点 GPU，两个 sbatch 仅差 partition/端口/脚本名）：
# mp.spawn 的 env:// 协议需要 MASTER_ADDR，单节点 localhost 即可；
# --mem=0 = 不限内存（与 values 的"CPU/MEM 不设"一致，Slurm 看到 RealMemory 全量）
#SBATCH --partition=b300 -N 1 --ntasks-per-node=1 --gres=gpu:8 --cpus-per-task=8 --mem=0
export MASTER_ADDR=127.0.0.1
export MASTER_PORT=29516                       # MI325X 版 29517
python3 /shared/rx-slurm2-test/b300_ar_16g.py  # mp.spawn 内部 fork，不用 srun

# 实验 3（跨节点 CPU）：MASTER_ADDR 取节点表首名（7.2 纯 srun 版的关键行同款）；
# srun 拉起，grep 守卫确认 MASTER_ADDR 已随环境传播到 rank
#SBATCH --partition=all -N 2 --ntasks-per-node=1 --gres=gpu:0 --cpus-per-task=2 --mem=4G
export MASTER_ADDR=$(scontrol show hostnames $SLURM_JOB_NODELIST | head -n1)
srun --mpi=pmix_v5 bash -c \
  "env | grep -q MASTER_ADDR && python3 /shared/rx-slurm2-test/rx2_cpu_tcp_1g.py"
```

实验 3 的落点实测是 `mi325-0 + b300-0`（`--gres=gpu:0` 明确不要 GPU，在两台 GPU 节点上跑 CPU-only 作业）——恰好就是将来跨节点 RDMA 要走的同一对节点。

<a id="c9-3"></a>

### 9.3 实验中踩的坑（实测记录）

**① `mp.spawn` 需要 `MASTER_ADDR`（作业 32 失败）：** sbatch 不设则 8 个子进程全部 `ValueError: MASTER_ADDR expected, but not set`——`init_process_group(env://)` 的要求，sbatch 环境不会自带。单节点 `127.0.0.1` 即可（7.2 的纯 srun 版跨节点用 `scontrol` 取首节点名，本章两种写法都实测过）。

**② `HSA_OVERRIDE_GFX_VERSION` 反而坏事（作业 35 失败）：** 首次提交 MI325X 作业时设 `HSA_OVERRIDE_GFX_VERSION=9.42` 试图抑制 `amdgpu.ids` 警告——`mp.spawn` 的 8 个子进程全部 `RuntimeError: No HIP GPUs are available`（HSA 运行时拒绝初始化）。MI325X 本身就是 gfx942、被 ROCm 正常识别，**不需要也不应该 override**；去掉后作业 36 全通。**教训：`HSA_OVERRIDE_GFX_VERSION` 只在 GPU 不被 ROCm 识别时使用，被识别的 GPU 设了反而坏事。** `amdgpu.ids` 警告照旧（无影响）。

**③ 配置层的坑（部署时已处理，详见 [8.4 ①②](#c8-4)）：** Multus 注解放 `metadata.annotations`（非 `podSpec`）即 [8.4 ①](#c8-4)，NAD 引用带 ns 前缀（`default/roce-net-fabric*`）即 [8.4 ②](#c8-4)。

**结果文件清单**（`medium/rx-slurm2-test/`，11 个文件）：3 个代码 + 3 个 sbatch + 5 轮输出（含 2 次失败的完整日志——作业 32/35，是坑 ①② 的实证）。

[↑ 回到目录](#top)

---

<a id="appendix"></a>

## 附录：实测命令输出

正文引用的原始输出存档（未裁剪），供核对与排障对照。

### A.1 节点与资源清单（2026-11-22，nuc，`kubectl`）


节点池与机型（1.5 表的实况；GPU 列对应 1.7 的盘点——allocatable 就是 NodeSet values 申请的来源）：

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
（其余 4 个 CPU 节点均为 <none>/<none>）
```


### A.2 全集群 pod 清单（2026-11-22，nuc，`kubectl get pods -A -o wide`）


6 个命名空间 78 个 pod 全部 Running（节选 `-o wide` 去掉 NOMINATED/READINESS 列；2.6 组件盘点、各章验证表的原始证据）。看点：① 每类 DaemonSet（cilium、csi-do-node、do-node-agent、telemetry、ssh-pubkey-installer、rclone-ds、Multus、ip-preserving-host-device-cni）各 6 pod 覆盖全部节点；② 两个 GPU 节点多出 GPU/fabric 组件（device plugin、rdma-shared-dp、DCGM/AMD exporter）；③ rx-slurm1/2 各 6 pod（controller 2/2、accounting、restapi、login、worker×2 或 ×2），worker 落点与 6.4/8.4 一致；④ 个别 RESTARTS（accounting、multus、hubble-relay）均为 1-3 次的历史重启，当前健康。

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


### A.3 rx-slurm1 的 Slurm 视图与作业史（2026-11-22，login 内）


切片托管模式的实况——注意 `sinfo` 的 `%c` 显示 **CPUTot=8**（宿主机核数），**可调度的 `CPUEfctv=4`**（pod 限额 4 核，`scontrol` 才看得到；6.4 验证表与此一致）：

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

全部作业的记账（`sacct -X`；作业 5/11 是 7.4 坑 ①② 的失败实录，7/12/9 是三个 allReduce 实验）：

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


### A.4 rx-slurm2 的 Slurm 视图（2026-11-22，login 内，`sinfo`）


全量托管模式的实况（8.4 验证表"CPU/MEM 全量"行的原始证据；`%c` 列是 CPUTot，`%m` 是 RealMemory）：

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

（多集群注册 `sacctmgr show cluster` 的原始输出见 A.5。）


### A.5 共享记账库的多集群注册（sacctmgr，rx-slurm2 login 内）


`sacctmgr show cluster`——两套集群共存于同一个 MariaDB（3.2 的共享设计；8.4 验证表"记账"行的原始证据）。在 rx-slurm2 的 login 里就能看到 rx-slurm1 的注册行（3.3：`sacctmgr show cluster` 查的是共享注册表，任何活集群都能当"总台"）：

```
root@rx-slurm2-login-rx-slurm2-794dcd7b96-trskl:~# sacctmgr show cluster
   Cluster     ControlHost  ControlPort   RPC     Share GrpJobs       GrpTRES GrpSubmit MaxJobs       MaxTRES MaxSubmit     MaxWall                  QOS   Def QOS 
---------- --------------- ------------ ----- --------- ------- ------------- --------- ------- ------------- --------- ----------- -------------------- --------- 
 rx-slurm1    10.121.0.101         6817 11520         1                                                                                           normal           
 rx-slurm2    10.121.0.139         6817 11520         1                                                                                           normal           
```


### A.6 GPU worker 内部的设备清单（2026-11-22，`kubectl exec ... -c slurmd`）


8.4 验证表"GPU / RDMA verbs / fabric NIC"行的原始证据——RDMA 双层交割后的容器视角：

```
# B300 worker（nvidia-smi -L → 8 张卡；ibv_devinfo -l → 20 个 HCA：16 RoCE VF + 4 IB 端口）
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

# MI325X worker（/dev/infiniband 8 组 uverbs/umad；ip link 数出 8 个 fabric 网卡，即 Multus 直通的 rail-only 8 轨）
$ kubectl -n rx-slurm2 exec rx-slurm2-worker-mi325-0 -c slurmd -- ls /dev/infiniband
rdma_cm umad0-7 uverbs0-7
$ ... -- sh -c 'ip -br link | grep -c fabric'
8
```


### A.7 Helm 账本清单与 rx-slurm2 版本序列（2026-11-22，nuc）


`helm list -A`——全集群 6 个 release 各一本账（3.1 的记账机制、4.2 的盘点命令）：

```
NAME                    NAMESPACE       REVISION        UPDATED                                 STATUS          CHART                APP VERSION
cert-manager            cert-manager    1               2026-11-21 17:33:28.321965728 -0800 PST deployed        cert-manager-v1.21.3           v1.21.3    
mariadb-operator        mariadb         1               2026-11-21 17:19:01.125354413 -0800 PST deployed        mariadb-operator-26.10.2       26.10.2    
mariadb-operator-crds   mariadb         1               2026-11-21 17:18:59.163069348 -0800 PST deployed        mariadb-operator-crds-26.10.2  0.0.0      
rx-slurm1               rx-slurm1       1               2026-11-21 21:17:35.55496484 -0800 PST  deployed        slurm-1.2.4                26.05      
rx-slurm2               rx-slurm2       3               2026-11-22 11:36:06.792653429 -0800 PST deployed        slurm-1.2.4                26.05      
slurm-operator          slinky          1               2026-11-21 17:34:50.194706352 -0800 PST deployed        slurm-operator-1.2.4           1.2.4      
```

`helm history rx-slurm2 -n rx-slurm2`——单本账的版本序列；REVISION 3 即两轮 upgrade 的痕迹（8.4 的两个坑：Multus 注解字段、NAD ns 前缀，每修一个升一版）：

```
REVISION        UPDATED                         STATUS          CHART           APP VERSION     DESCRIPTION     
1               Sun Nov 22 11:12:08 2026        superseded      slurm-1.2.4     26.05           Install complete
2               Sun Nov 22 11:24:24 2026        superseded      slurm-1.2.4     26.05           Upgrade complete
3               Sun Nov 22 11:36:06 2026        deployed        slurm-1.2.4     26.05           Upgrade complete
```

[↑ 回到目录](#top)

---
