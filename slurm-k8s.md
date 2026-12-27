<a id="top"></a>

# Slurm over Kubernetes：集成方式与选型

> **来源与可信度**
> - Slinky 部分来自 `SlinkyProject/slurm-operator`、`slurm-bridge` 仓库文档（已阅读，克隆在 nuc 的 `backup/ref/`）。
> - 业界实践来自 2026-11 的联网检索，多为厂商自述，无独立市场调研。
> - K8S 原生方案来自通用知识，未核实。
> - 文中标注"实测"的内容来自本项目在 DOKS 上的部署和实验（`basic.md`），以及 2026-12 完成的容器作业 POC（`containerized-jobs/` 软件包：`containerized-jobs-concepts.md` + `containerized-jobs-poc.md`）；标注"未实测""推断"的内容是根据文档推断的。
>
> **配套文档：** 实操记录见 `basic.md`；概念和原理见 `concepts.md`：[Operator（第 1 条）](concepts.md#operator)、[GPU 驱动与工具（第 11 条）](concepts.md#gpu-userland)、[故障检测与处理（第 16 条）](concepts.md#fault-handling)、[使用方式（第 14 条）](concepts.md#usage)、[伸缩原理（第 15 条）](concepts.md#scaling)、[Slinky 各组件（第 10 条）](concepts.md#components)。容器作业（pyxis + enroot）的原理与实操见 `containerized-jobs/` 软件包。

## 目录

1. [背景](#s1)
2. [集成方式一览](#s2)
3. [模式 A：Slurm 运行在 K8S 里](#s3)
   - [3.1 组件映射](#s3-1) · [3.2 作业如何运行](#s3-2) · [3.3 运行时底座与多集群](#s3-3) · [3.4 operator 的联动](#s3-4) · [3.5 要求与限制](#s3-5) · [3.6 容器作业（可选）](#s3-6)
4. [模式 B：slurm-bridge](#s4)
5. [其他模式与替代方案](#s5)
6. [业界实践](#s6)
7. [选型建议](#s7)
8. [本项目的实测验证](#s8)
9. [参考](#s9)

---

<a id="s1"></a>

## 1. 背景

| | Slurm | Kubernetes |
|---|-------|------------|
| 典型负载 | 有限时长的批作业、MPI、多节点训练 | 长期运行的服务 |
| 资源需求 | 明确，含拓扑 | 相对宽松，多为单节点 |
| 策略 | 严格：fairshare、QoS、抢占、预留、backfill | 较松 |
| 资源池 | 固定 | 可弹性伸缩 |

常见诉求：用户保留 `sbatch/srun`、队列和配额的使用方式，平台用 K8S 统一做部署、升级、自愈、弹性和监控。

[↑ 回到目录](#top)

---

<a id="s2"></a>

## 2. 集成方式一览

| 模式 | 一句话 | 定位 | 代表 |
|------|--------|------|------|
| **A. Slurm 运行在 K8S 里** | Slurm 各组件是 pod，作业在 slurmd pod 里运行 | **主流** | Slinky slurm-operator、CoreWeave SUNK、Nebius Soperator |
| **B. Slurm 作为 K8S 调度器** | K8S pod 由 Slurm 决定放哪里 | 较新，适合容器化负载 | Slinky slurm-bridge |
| C. 混合 | 部分组件在 K8S，部分在裸金属/VM | 迁移场景 | Slinky 的 hybrid 支持 |
| 不用 Slurm | K8S 原生批调度 | 云原生团队 | Kueue、Volcano、Kubeflow、KubeRay |

> Slurm 与 K8S 各管各的机器、互不集成，不属于集成方式，只是对照基线：两类负载都不大时直接分开即可，缺点是资源无法互相调剂。

[↑ 回到目录](#top)

---

<a id="s3"></a>

## 3. 模式 A：Slurm 运行在 K8S 里

以 Slinky slurm-operator 为例。

<a id="s3-1"></a>

### 3.1 组件映射

| Slurm 概念 | K8S 对象 | 说明 |
|------------|----------|------|
| slurmctld | `Controller` CRD | 可开 HA（需 RWX PVC） |
| slurmd 计算节点 | `NodeSet` CRD，**每个 pod 对应一个 Slurm 节点** | 同构的一组 worker |
| 登录节点 | `LoginSet` CRD | 提交节点，用户身份通过 SSSD |
| slurmdbd | `Accounting` CRD | 可选 |
| slurmrestd | `RestApi` CRD | operator 通过它读写 Slurm 状态 |
| 配置 | ConfigMap（configless） | slurmd 启动时从 slurmctld 拉取 |

部署用两个 Helm chart：`slurm-operator`（operator + CRD）和 `slurm`（用 CRD 描述一套 Slurm 集群）。

<a id="s3-2"></a>

### 3.2 作业如何运行

- 作业是 pod 里 `slurmd` 拉起的**进程**，不会为每个作业创建 K8S pod。K8S 只看到 NodeSet pod 占着若干 CPU/GPU。
- 软件环境来自 slurmd 镜像或共享存储（如 `/shared` 里的 conda/venv）；换环境就换镜像，或另建 NodeSet 对应另一个分区。
- GPU 由 device plugin 分给 pod，再由 `gres.conf` 映射给 Slurm。NVIDIA 的驱动工具（`nvidia-smi`、`libcuda`）由节点上的运行时在容器启动时注入，AMD 没有对应机制，ROCm 要自建镜像（实测，见 [第 11 条](concepts.md#gpu-userland)）。
- 资源是两层的：K8S 决定 pod 占多少，Slurm 在 pod 内部再分配给作业。给 slurmd 设置 CPU 和内存 limits 后，operator 会把它们作为环境变量（`POD_CPUS`、`POD_MEMORY`）传给 slurmd：实测 `CPUEfctv` 和作业分配的内存与 pod 限制一致，但节点登记的 `RealMemory` 仍是宿主机内存，需要时用 `extraConfMap` 显式声明。
- slurmd 容器是**特权容器**（operator 写死，不是配置项），会看到宿主机的全部设备（实测）。
- pod 数量由 `replicas` 决定，不一定与 K8S 节点 1:1；要 1:1 用 NodeSet 的 DaemonSet 模式（`scalingMode`）。

<a id="s3-3"></a>

### 3.3 运行时底座与多集群

- 一个 Slurm 集群的 CUDA/ROCm 版本由其 slurmd 镜像决定；换版本就换镜像，或另建 NodeSet，无需改动节点。所以直接运行代码即可，不必靠嵌套容器换环境。
- 一个 K8S 里可以有多套 Slurm 集群（每套是一个 Helm release + 一组 CRD，可分命名空间；operator 默认监听所有命名空间，也可用 `namespaces` 限定）。例如 CUDA 与 ROCm 各一套，或不同团队各一套。（据 operator 文档推断，未实测。）
- 镜像里的 CUDA/ROCm 只是用户态库，**内核驱动在宿主机**，镜像版本需与节点驱动兼容。分工因厂商而异（实测）：NVIDIA 的驱动用户态库由运行时从节点注入，镜像只需 CUDA 工具包；AMD 的 ROCm 用户态要整套放进镜像（[第 11 条](concepts.md#gpu-userland)）。
- 多个集群之间，GPU 由 device plugin 按整卡分给各自的 pod，不能共享同一张卡；每套集群还各自占用 slurmctld、login 等管理面资源。
- 同一集群内用户之间的环境差异（Python、框架版本），仍需靠共享存储里的 conda/venv 或多个 NodeSet。

<a id="s3-4"></a>

### 3.4 operator 的联动

以下行为在本项目里都做过实测（时间线见 `basic.md` 4.11，原理见 [第 15 条](concepts.md#scaling)）：

- **状态写回：** Slurm 节点状态写回 pod 的 condition（`SlurmNodeState*`，实测 `SlurmNodeStateIdle`）。
- **动态注册：** slurmd 以动态节点注册（`-Z` 加 `--conf-server`），pod 增减无需改 `slurm.conf`；新增 `h100-1`，13 秒 Ready、14 秒 `idle`。
- **缩容先 drain：** 在节点上跑着 90 秒作业时缩容，节点 1 秒后进入 `drng`，作业完整跑完（`COMPLETED`），pod 在缩容后 108 秒才被删除。
- **运行中作业的保护：** NodeSet 缺省带 PDB（`maxUnavailable: 0`），选择由 operator 动态设置的标签 `pod-protect=true` 的 pod；作业运行时才有这个标签，用来挡住对忙碌 pod 的自愿驱逐。
- **节点记录保留：** 缩容后 Slurm 里的节点记录保留为 `drain`（缺省 `pruneSlurmNodeRecords: Never`），再次扩容时自动重用。
- **缩到 0：** NodeSet 可缩到 0，期间提交的作业保持 `PENDING`，节点回来后自动运行；配合 KEDA/HPA 可按 Slurm 指标（如排队数）自动伸缩（上游文档支持，本项目未搭建）。

<a id="s3-5"></a>

### 3.5 要求与限制

- Slurm 须使用 configless、`auth/slurm`、`auth/jwt`、`use_client_ids`；最低 Slurm 25.11。
- 版本：chart 的 `kubeVersion` 为 `>= 1.29.0-0`；官方兼容矩阵里 1.2.X、1.3.X 支持 K8S 1.35–1.37（1.3.0 目前只有预发布 `1.3.0-rc1`）。本项目用 1.2.4，K8S 1.36.6（basic 集群）与 1.37.2（容器作业 POC 集群，安装级与 CR 实例级首验均过）。
- 家目录和共享数据需要 RWX 存储。
- 多节点 GPU 性能取决于 RDMA 网卡是否接入 pod（Multus/SR-IOV），见 operator 的 `docs/usage/sriov.md`。
- 排错要看两层：K8S 管 pod，Slurm 管作业。
- **扩容的单位是整块 GPU 节点：** 每个 slurmd pod 独占 1 张 GPU，且每个 K8S 节点最多一个 slurmd pod，所以 NodeSet 的最大副本数等于该类型的 GPU 节点数；只加副本不加节点，新 pod 一直 `Pending`（实测）。
- **登录节点的缺省值要改：** chart 缺省把登录 Service 设为 `LoadBalancer`（会创建公网负载均衡器），只在集群内使用时要改成 `ClusterIP`；用户身份缺省只有 root，多用户要自己接 LDAP/SSSD（[第 14 条](concepts.md#usage)）。

<a id="s3-6"></a>

### 3.6 容器作业（可选，已有实测）

默认就是直接运行代码。若用户要沿用 `--container-image`，可用 pyxis + enroot：

- 官方提供 `slurmd-pyxis`、`login-pyxis` 镜像，配置 `plugstack.conf`（必须用通配符 `include /usr/share/pyxis/*`），建议单独的 NodeSet 和分区。
- **已实测通过（2026-12，专用集群：K8S 1.37.2，MI325X×2 + MI350X×1，见 `containerized-jobs/`）**：
  - 上游 `slurmd-pyxis` 对 ROCm 容器**开箱即用，零自建**；登录节点按官方要求 `privileged: true`，计算节点无需额外配置（slurmd 本来就是特权容器，operator 写死）。
  - 容器**只换 rootfs**，网络/IPC/设备命名空间全部继承 worker pod——K8S 交给 pod 的 GPU/RDMA 设备、fabric 网卡天然进容器，仅共享存储需 `--container-mounts` 显式 bind。
  - 容器内 GPU/RDMA/NIC/NFS 四要素全访问；**GPU Direct RDMA 已验证**：跨两节点 16-GPU AllReduce busbw 337 GiB/s，单节点 8-GPU 367 GiB/s——容器不是性能边界。
  - per-job GPU 隔离为 **env 软隔离**（`ROCR/CUDA_VISIBLE_DEVICES`），多用户须配 `ConstrainDevices=yes`。
- 适用边界：pyxis 适合**作业型**容器（跑完即退）；本身就是容器的常驻负载仍更适合模式 B 或 K8S 原生方案。

[↑ 回到目录](#top)

---

<a id="s4"></a>

## 4. 模式 B：slurm-bridge

**定位：** 在 K8S 里增加第二调度器 `slurm-bridge-scheduler`，由 Slurm 决定 K8S 工作负载的位置，K8S 与 Slurm 工作负载共用硬件。

**流程（Slurm 的 external job 机制）：**
1. pod 创建到受管命名空间，admission webhook 改 `schedulerName`，pod 先处于 `SchedulingGated`。
2. controller 在 Slurm 里登记一个 held 的外部作业。
3. Slurm 按优先级、QoS、fairshare、抢占、拓扑分配节点。
4. 调度器把 pod 绑定到该节点，**由 kubelet 启动 pod**。

**与模式 A 的区别：** A 里作业是 slurmd 的进程；B 里工作负载是真正的 K8S pod，Slurm 只做排队、记账和选位置。

**支持的负载：** Pod、Job、JobSet、LeaderWorkerSet、内置 PodGroup（多节点同时启动用它）。Slurm 属性通过 `slurmjob.slinky.slurm.net/*` 注解指定。

**节点接入：**

| 方式 | 做法 | slurmd | 能否跑 `sbatch` |
|------|------|--------|----------------|
| External nodes | 给 K8S 节点打 `scheduler.slinky.slurm.net/external-node: "true"`，bridge 在 Slurm 里创建 `State=External` 节点 | **没有** | 不能（节点只是占位，用于记账和调度） |
| Hybrid nodes | kubelet 与 slurmd 并存（slurmd 由 operator 的 DaemonSet 模式 NodeSet 管理，或装在宿主机） | 有 | 能，但同一时刻一个节点只能跑一类作业 |

两种方式都必须有 Slurm 控制面（slurmctld、slurmrestd），bridge 通过 REST API 和 JWT 与之通信。"不能跑 `sbatch`"是根据 external 节点无 slurmd 推出的，文档未逐字说明。

**主要限制：** 默认整节点独占；不支持 pod resize、topologySpreadConstraints、required 亲和（放置需求用 Slurm 分区或约束表达）。支持 DRA（CPU、NVIDIA GPU/MIG、DRANET）和 device plugin。

**版本（与本集群相关）：** bridge 1.0–1.2 不支持 K8S 1.37，1.3.X 才支持；已发布的 chart 最新为 1.2.4，main 为 1.4.0-rc1。本集群 K8S 为 1.36.6，已发布的 bridge 1.2.x 在官方支持范围内（若将来升级到 1.37 则不在范围内）。内置 PodGroup 在 K8S 1.36 上使用 `scheduling.k8s.io/v1alpha2`，依赖 `GenericWorkload` 特性门，DOKS 是否可开未验证。

[↑ 回到目录](#top)

---

<a id="s5"></a>

## 5. 其他模式与替代方案

- **C. 混合：** Slinky 的 CRD 允许只把部分组件放进 K8S，例如 slurmctld 在裸金属上，K8S 里的 NodeSet 提供弹性算力。需共享 `slurm.key`、`jwt.key` 并打通网络。适合已有 Slurm 集群的渐进迁移。
- **K8S 原生替代：** Kueue（排队与配额）、Volcano（gang 调度）、Kubeflow Trainer/PyTorchJob（分布式训练）、KubeRay、Flux Operator。适合没有 Slurm 历史包袱的团队。

[↑ 回到目录](#top)

---

<a id="s6"></a>

## 6. 业界实践

- **Slinky（SchedMD，现属 NVIDIA）：** 检索结果称 NVIDIA 已于 2025 年底收购 SchedMD；NVIDIA 自称 Slinky 已在超过 1000 个 GPU worker 节点、8000+ GPU 的集群上生产运行（自述）。Slinky 1.2.0 于 2026 年 7 月发布。Crusoe 基于 Slinky v1.0 推出托管 Slurm on K8S，Rafay 提供 Slurm-as-a-Service，DigitalOcean 也有 Slinky 入门教程。
- **CoreWeave SUNK：** 通过 Helm chart、CRD 和 operator 部署，Slurm 节点是 K8S pod（不同于 K8S Node）；带自定义 K8S 调度器，让 Slurm 与 K8S 事件互相同步，两边共享同一批 GPU。官方文档以 CoreWeave 自有技术呈现，2023 年曾有"将开源"的说法，目前未找到确认。
- **Nebius Soperator：** 开源，`SlurmCluster` 资源由 operator 转成可用集群。特点是"jail"共享根文件系统（PV 挂到 worker 和登录节点，用户看到的就是 `/`），保证节点环境一致；部分目录仍保持本地。代价：共享文件系统变慢或不可用时所有节点一起受影响（第三方文章观点）。另有托管版 Managed Soperator。
- **AWS SageMaker HyperPod：** 同时支持 Slurm 和 EKS 两种编排，AWS 称可在同一集群的两种编排间共享算力。

**小结：** 「Slurm 跑在 K8S 里，用户保留 `sbatch`」（模式 A）是几家云厂商的主流做法；模式 B（bridge）未检索到独立的采用案例。

[↑ 回到目录](#top)

---

<a id="s7"></a>

## 7. 选型建议

| 业务场景 | 推荐 |
|----------|------|
| 团队习惯 `sbatch/srun`，代码直接在节点上运行 | **模式 A** |
| 同上，但用户要 `--container-image` | **模式 A + pyxis**（已实测：开箱即用、性能不打折；隔离为 env 软隔离） |
| 工作负载本身是容器（PyTorchJob、Job、推理），又要 Slurm 统一排队/配额 | **模式 B**（注意版本） |
| 已有 Slurm 集群，想借 K8S 弹性扩容或迁移 | 模式 C |
| 没有 Slurm 历史包袱，以 Ray/Kubeflow/推理为主 | K8S 原生（Kueue/Volcano 等） |
| 同一批 GPU 服务两类用户 | 模式 B，或直接把节点拆成两个池（规模小时更简单，此为判断，非文档结论） |

**决策顺序：**
1. 需要 Slurm 的使用方式（`sbatch`、队列、配额）吗？否 → K8S 原生。
2. 作业是直接运行的代码，还是本身就是容器？前者 → 模式 A；后者 → 模式 B。
3. 已有 Slurm 集群吗？有 → 考虑模式 C。

**本项目：** DOKS（K8S 1.36.6）上 1 × H100 + 1 × MI325X 的 NVIDIA/AMD 混合 GPU 集群，用户以 Slurm 方式直接运行代码，采用**模式 A**，每种 GPU 一个 NodeSet 和分区（部署方案见 `basic.md` 第 4 章）。容器作业（pyxis + enroot）已于 2026-12 在专用集群（2 × MI325X + 1 × MI350X，K8S 1.37.2）完成 POC，全部通过（见 `containerized-jobs/`）；bridge 与 K8S 原生方案的对照仍属将来事项。实测结果见第 8 节。

[↑ 回到目录](#top)

---

<a id="s8"></a>

## 8. 本项目的实测验证（模式 A）

模式 A 在本项目（basic 集群：DOKS 1.36.6，Slurm 26.05.6，slurm-operator 1.2.4，1 × H100 + 1 × MI325X）上做过部署和实验，结论如下（细节和命令见 `basic.md`）；随后在专用 POC 集群上验证了容器作业（见本节末尾）：

| 项目 | 结论 |
|------|------|
| 部署 | **已验证。** 两个 NodeSet（H100、MI325X）各对应一个分区，记账接 MariaDB，共享 `/shared` 用 NFS，约 30 秒全部就绪 |
| 调度和 GPU | **已验证。** `srun` 跨两种 GPU 节点，`nvidia-smi`、`--constraint`、默认分区、并行单卡作业都正常 |
| 记账 | **已验证。** slurmdbd 建了 34 张表，`sacct` 有作业记录 |
| 访问 | `kubectl exec` 进登录节点、controller 内执行、集群内 REST API 提交作业都**已验证**；SSH 和多用户**未配置** |
| 扩缩容 | **已验证。** 扩容 13 秒 idle；缩容先 drain，运行中的作业跑完才删 pod；缩到 0 作业排队、回来后自动运行；删除 pod 后 46 秒内恢复 |
| 故障检测 | **只有一部分。** 有 K8S 节点状态、DOKS 的 GPU 状态、device plugin 健康；Slurm 没有 `HealthCheckProgram`；operator 的联动和 DOKS 自动修复**都没有配置**（自动修复的示例已用 `--dry-run` 校验，未应用） |
| 自动伸缩 | **未搭建**（没有 Prometheus、KEDA，节点池也没开自动伸缩） |

**没有测试的（指本表所列 basic 集群）：** 多套 Slurm 集群并存（3.3）；模式 B（slurm-bridge）和模式 C；SSH 和多用户身份；超过 2 个节点的规模。容器作业（pyxis）与节点间多节点 GPU 通信（NCCL/RCCL、GPU Direct RDMA）后来在**专用 POC 集群**上完成验证（见下）。

**容器作业 POC（2026-12，专用集群 rs-slinky-poc：K8S 1.37.2，2 × MI325X×8 + 1 × MI350X×8，slurm-operator/slurm chart 1.2.4）：**

| 项目 | 结论 |
|------|------|
| 部署 | **已验证。** pyxis NodeSet（mi325x8 ×2 + mi350x8 ×1）+ 分区，MariaDB 记账，NFS `/shared` |
| 容器作业 | **已验证。** `srun/sbatch --container-image` 对 ROCm 容器开箱即用、零自建；`--container-name` 复用、`--container-save` 跨节点导出均可用 |
| 容器内资源访问 | **已验证。** GPU/RDMA verbs/fabric 网卡/NFS 四要素全访问——enroot 只换 rootfs，其余继承 worker pod |
| 性能 | **已验证。** 单节点 8-GPU AllReduce busbw **367 GiB/s**；跨两节点 16-GPU **337 GiB/s**（GPU Direct RDMA，NCCL 日志定案）——容器不是性能边界 |
| 隔离 | **已验证为 env 软隔离。** `--gres=gpu:4` 作业只见 4 卡；`ENROOT_RESTRICT_DEV=y` 在 pod 语境不可用；硬隔离须 `ConstrainDevices=yes` |
| AMD 特有 | MI350X 的 ionic NIC 需 `libionic1` 装进训练镜像层（漏装则 NCCL 静默回退 TCP）；MI325X（mlx5）不需要 |

细节、命令与全部工件见 `containerized-jobs/` 软件包（`containerized-jobs-concepts.md` + `containerized-jobs-poc.md`）。

**实测后对选型的补充：**

- **特权容器：** slurmd 是特权容器且不可配置，对多租户或安全要求高的环境要评估。
- **内存视图：** Slurm 登记的内存是宿主机的，与 pod 限制不一致，需要显式声明 `RealMemory`。
- **GPU 工具链：** AMD 节点要自建 ROCm 镜像；NVIDIA 节点的驱动工具由运行时注入，但 CUDA 工具包仍要自己提供。
- **粒度：** 一个 GPU 节点一个 slurmd pod，Slurm 节点与 K8S 节点 1:1，扩容单位是整块节点。
- **入口和身份：** 缺省只有 root 和 `kubectl exec` 这一种入口，面向研究人员要补 SSH 和身份服务。

[↑ 回到目录](#top)

---

<a id="s9"></a>

## 9. 参考

**Slinky**
- https://github.com/SlinkyProject/slurm-operator（`docs/concepts/`、`docs/usage/`：hybrid、pyxis、autoscaling、sriov）
- https://github.com/SlinkyProject/slurm-bridge（`docs/architecture.md`、`workload.md`、`config.md`、`podgroup.md`）
- https://github.com/DO-FDE/slinky-on-doks

**本项目**
- `basic.md`（实操记录）、`concepts.md`（概念与原理）
- `containerized-jobs/`（容器作业 POC 软件包：`containerized-jobs-concepts.md`、`containerized-jobs-poc.md`、全部部署与测试工件）
- https://docs.digitalocean.com/products/kubernetes/how-to/configure-automatic-node-remediation/（DOKS 自动节点修复）

**业界**
- https://docs.coreweave.com/coreweave-machine-learning-and-ai/training/sunk
- https://nebius.com/blog/posts/soperator-in-open-source-explained
- https://crusoe.ai/blog/slurm-on-crusoe-managed-kubernetes-how-we-built-managed-gpu-training-infrastructure
- https://www.hpcwire.com/2026/05/15/slurm-vs-kubernetes-in-the-age-of-ai/
- https://aws.amazon.com/sagemaker-ai/hyperpod/

[↑ 回到目录](#top)
