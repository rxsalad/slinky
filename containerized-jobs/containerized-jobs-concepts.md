<a id="top"></a>

# 容器作业：Pyxis + Enroot 原理与方案

> [English version](containerized-jobs-concepts-en.md) · 本文是 **Slurm-native containerized jobs**（无 daemon 容器作业）的原理与方案文档：让 Slinky（Slurm in Kubernetes——Slurm 组件作为 pod 运行，作业在 slurmd pod 里执行）的 slurmd worker pod 在运行作业时拉起容器——不借助宿主机 Docker daemon，用 pyxis（Slurm SPANK 插件）+ enroot（daemonless 运行时）实现 `srun/sbatch --container-image`。
>
> **来源与可信度**
> - Slinky 部分：上游 SlinkyProject/slurm-operator 仓库文档（已阅读）；业界部分来自 2026-12 的联网检索——AMD 官方 Instinct Container Toolkit 文档（Enroot/Pyxis 专章）、TensorWave（MI325X 云，pyxis 生产实践）、OLCF Frontier / CSC LUMI 容器文档（另一派 Apptainer/SingularityCE 的对照），多为厂商与超算中心自述。
> - 标注 **"POC 实测"** 的内容来自 `containerized-jobs-poc.md`（已完成，busbw 367/337 GiB/s）；未标注的为文档研读或推断。
>
> 命名口径：本文把这条路线称为 **"Slurm-native containerized jobs（Pyxis + Enroot，daemonless）"**——容器是 Slurm 作业语义的一部分，而不是绕过 Slurm 去借宿主 daemon。对照拓扑是 DooD（Docker-out-of-Docker）和 DinD（Docker-in-Docker）。

## 目录

- **[1. 方案定位](#cj1)**
  - [1.1 一句话定位](#cj1-1)
  - [1.2 解决什么问题](#cj1-2)
  - [1.3 业界采用情况](#cj1-3)
- **[2. 组件与工作原理](#cj2)**
  - [2.1 pyxis 与 enroot](#cj2-1)
  - [2.2 工作原理](#cj2-2)
  - [2.3 拓扑对照](#cj2-3)
  - [2.4 命名空间原理](#cj2-4)
  - [2.5 两层镜像模型](#cj2-5)
- **[3. GPU/RDMA 与隔离](#cj3)**
  - [3.1 AMD GPU 的特殊性](#cj3-1)
  - [3.2 RDMA 设备与网卡传递](#cj3-2)
  - [3.3 per-job GPU 隔离的传导链](#cj3-3)
- [参考文献](#cj4)

---

<a id="cj1"></a>

## 1. 方案定位

<a id="cj1-1"></a>

### 1.1 一句话定位

**用户提交的还是普通的 sbatch/srun 作业，只是多一个参数**——`srun --container-image=rocm/pytorch ...`——作业就运行在该 OCI 镜像转换出的容器文件系统里。容器没有独立的生命周期基础设施：**没有 daemon、没有嵌套的 K8S/Docker 对象，它是 slurmd 进程的普通子进程**，Slurm 的调度、cgroup、记账对它完全有效。

三个名字：

| 名字 | 是什么 |
|------|--------|
| **pyxis** | NVIDIA 开源的 Slurm **SPANK 插件**：把 `--container-image` 等参数注入 sbatch/srun，在 slurmd 侧调用 enroot |
| **enroot** | NVIDIA 开源的 **daemonless 容器运行时**：OCI 镜像 → squashfs → 作为普通进程启动 |
| **SPANK** | Slurm 的插件机制（Slurm Plug-in Architecture for Nodes）：在作业生命周期各环节挂载回调 |

<a id="cj1-2"></a>

### 1.2 解决什么问题

**需求**：slurmd worker pod 运行任务时能拉起容器（训练容器，自带整套软件栈）。

**为什么不能借宿主 Docker（DooD）**：DOKS 节点跑 containerd，**没有 dockerd**（POC 实测）；自己装 Docker 不受支持、节点重建即丢。DooD 还有两个 Slurm 语义硬伤：容器**游离在 slurmd cgroup 之外**（记账/内存控制失明），K8S 层也看不见。

**pyxis + enroot 是同一需求的 Slurm 原生答案**：

| 客户模型（DooD 写法） | 本方案的等价物 | 状态 |
|---|---|---|
| 挂 `docker.sock` 起 sibling 容器 | pyxis 在 slurmd pod 内 import + 起容器，无 daemon | ✅ POC 全通 |
| `docker run --privileged` | **不需要**——slurmd pod 本来就是特权容器（operator 写死） | ✅ 天然覆盖 |
| `docker run --network host` | **不需要**——enroot 容器继承 slurmd pod 的网络命名空间 | ✅ 天然覆盖 |
| `docker run --ipc host` | **不需要**——容器与 slurmd 同 IPC ns | ✅ 天然覆盖 |
| `docker run --gpus all` | 设备文件已由 device plugin 交进 slurmd pod | ✅ POC 实测 |
| `-v /data` | `--container-mounts=/shared:/shared` | ✅ POC 实测 |

**相对 DooD 的额外收益**：训练容器在 slurmd cgroup 内——Slurm 记账（AllocTRES、sacct）、内存超发控制、缩容 drain 语义全部有效；K8S 层可 `kubectl exec/logs` 进 slurmd 排障。

<a id="cj1-3"></a>

### 1.3 业界采用情况

| 谁 | 用什么 | 与本方案的关系 |
|----|--------|----------------|
| **AMD 官方** | Enroot + Pyxis 专章（Instinct Container Toolkit 文档） | 最权威的 AMD 侧背书 |
| **TensorWave**（MI325X GPU 云） | pyxis 生产实践 | 同硬件可对照 |
| **Frontier**（OLCF） | Apptainer（另一派） | 对照：用户显式调用，同属 daemonless |
| **LUMI**（CSC） | SingularityCE（另一派） | 同上 |
| NVIDIA / Slinky | 官方 pyxis 支持 + 专用镜像 | K8S 场景的现成底座 |

**两派分界**：pyxis+enroot 是"Slurm 参数原生"（`--container-image` 长在 sbatch/srun 上）；Apptainer/SingularityCE 是"用户显式调用"（`srun singularity exec ...`）。同属 daemonless 一派，可在同一 NodeSet 共存。

---

<a id="cj2"></a>

## 2. 组件与工作原理

<a id="cj2-1"></a>

### 2.1 pyxis 与 enroot

| | pyxis（Slurm 侧） | enroot（运行时侧） |
|---|---------|---------|
| 形态 | SPANK 插件（`.so`），配置在 `plugstack.conf` | 命令行工具集，无守护进程 |
| 职责 | 拦截 `--container-*` 参数；调 enroot 转换和启动 | OCI 镜像 → squashfs → 以普通进程启动 |
| 版本 | v0.20.0 | 3.5.0 |
| Slinky 官方支持 | ✅ 专用镜像 `slurmd-pyxis` / `login-pyxis` | ✅ 打包在上述镜像里 |

**pyxis 是什么：** 一个编译为 `.so` 的 Slurm SPANK 插件，"长"进 sbatch/srun 的参数解析和作业执行路径里。SPANK 机制允许插件在作业生命周期的三个上下文中各挂回调：

| SPANK 上下文 | 在哪跑 | pyxis 在这里做什么 |
|--------------|--------|-------------------|
| **local** | 用户提交端的 sbatch/srun 进程内 | 解析 `--container-image` 等参数，写进作业的环境和描述 |
| **allocator** | slurmctld 的作业分配阶段 | 传播容器配置（确保多节点作业各节点一致） |
| **remote** | 每个计算节点的 slurmd 内 | **核心工作**：调 enroot import（拉镜像转 squashfs）→ enroot start（挂载并启动容器）→ 作业进程在容器内运行 |

pyxis 添加的参数（srun/sbatch 通用）：

| 参数 | 作用 |
|------|------|
| `--container-image=<URI>` | OCI 镜像（`docker://`）或 `.sqsh` 文件路径 |
| `--container-name=<名>` | 命名容器——跨作业复用缓存（不指定则任务结束即删） |
| `--container-mounts=src:dst` | bind mount 到容器内（如 `/shared:/shared`） |
| `--container-writable` | 容器 rootfs 可写（默认只读——镜像不可变语义） |
| `--container-save=<路径>` | 作业结束后把容器导出为 `.sqsh`（供其他节点引用） |
| `--container-env=<var>` | 指定要透传到容器的环境变量 |
| `--container-workdir` | 容器内工作目录 |
| `--container-unshare=net` | 可选：为容器单独建网络命名空间（默认不建，继承 pod 网络） |

pyxis 自己不做容器——它是**编排者**：解析参数 → 找 enroot 干活 → 管理缓存路径（`/run/pyxis/<uid>/<名>.squashfs`）→ 清理。

**enroot 是什么：** 一个 daemonless 容器运行时命令行工具集（`enroot import/start/exec/create`），由 NVIDIA 开源。与 Docker/containerd 的根本区别是**没有守护进程**——每个命令都是一次性执行，容器就是普通进程：

| | Docker | enroot |
|---|--------|--------|
| 架构 | dockerd 守护进程 + 容器进程 | **无 daemon**——工具执行完即退，容器进程直接归调用者管 |
| 镜像格式 | 分层 overlay（AUFS/overlay2） | **squashfs**（只读、单文件，挂载即用） |
| 隔离 | 新建全部 ns（net/ipc/pid/mount/uts） | **只新建 mount ns**（换 rootfs），网络/IPC/设备继承父进程 |
| cgroup | 容器进独立 cgroup | **无嵌套 cgroup**——容器进程就在调用者的 cgroup 里 |
| 镜像存储 | `/var/lib/docker`（全局 image store） | `.sqsh` 文件（按用户/名称存放，pyxis 管理路径） |

enroot 的三步流程：

```
enroot import docker://rocm/pytorch:latest
      │  从 registry 拉 OCI 层 → 转成单个 squashfs 文件（.sqsh）
      ▼
enroot create rocm+pytorch+latest.sqsh
      │  解压 squashfs 为目录结构（rootfs）
      ▼
enroot start rocm+pytorch+latest
      │  clone(CLONE_NEWNS) → 挂 rootfs → exec 用户命令
      ▼
  容器进程 = slurmd 的子进程，普通 Linux 进程
```

关键设计决策：**enroot 不创建独立的网络/PID/IPC 命名空间**——容器进程看到的网络接口、进程列表、共享内存都和父进程（slurmd）一样。这正好满足 HPC 场景：容器是"换一套软件栈"，不是"隔离单元"。

与 Slinky 的接法只有一个关键配置：

```yaml
configFiles:
  plugstack.conf: |
    include /usr/share/pyxis/*     # 必须通配符
```

以及一条纪律：**SPANK 插件只对装了插件的节点生效**——pyxis 作业必须约束到专用 NodeSet（`--partition` / `--constraint`）。安装路径：AMD 指南是裸机 Slurm 手工装 deb 包（enroot 3.5.0 + pyxis v0.20.0 `make deb` + 手工写 plugstack.conf）；**Slinky 有现成镜像**，只需 values 的 `plugstack.conf` 一段配置即可。细节：sbatch 里镜像 URI 含 `#` 要转义（`nvcr.io\#...`）。

<a id="cj2-2"></a>

### 2.2 工作原理

```
① 用户：srun -p pyxis --gres=gpu:4 --container-image=rocm/pytorch:latest python3 train.py
      ▼
② pyxis（login 侧 SPANK）：登记 --container-* 参数进作业描述
      ▼
③ slurmctld 正常调度（与普通作业无差别：GRES、分区、记账）
      ▼
④ pyxis（slurmd 侧 SPANK）：查本地缓存，miss 则 enroot import docker:// → .sqsh
      ▼
⑤ enroot start：squashfs 挂为容器根文件系统，作业进程作为 slurmd 的子进程运行
      ▼
⑥ 作业结束，容器文件系统卸载；--container-name 可复用，--container-save 可导出
```

要点：**Slurm 全程知情**——容器只是执行环境的一个属性，不是绕过调度器的独立实体。

<a id="cj2-3"></a>

### 2.3 拓扑对照：本方案 vs DooD vs DinD

| | **本方案（pyxis+enroot）** | DooD | DinD |
|---|---|---|---|
| 拓扑 | 容器 = slurmd 的子进程 | pod → 宿主 dockerd → sibling 容器 | pod 里再跑一个 dockerd |
| 依赖 daemon | **无** | 宿主机 dockerd（DOKS **不存在**） | pod 内 dockerd（要特权 + 双层 overlay） |
| Slurm cgroup/记账 | ✅ 完全有效 | ❌ 容器在 cgroup 外 | ❌ 嵌套 cgroup |
| K8S 可见性 | ✅ kubectl exec/logs 即覆盖 | ❌ | ⚠️ 只见 DinD pod |
| 特权要求 | enroot 默认非特权 | pod 要挂宿主 socket | pod 必须特权 |
| GPU 交割 | 设备文件已在 pod 内 | 宿主 docker 的 GPU 工具链问题 | 嵌套层要再传设备 |

**业界通用描述："daemonless / containers-as-processes"**——容器是进程组，不是隔离单元。

<a id="cj2-4"></a>

### 2.4 命名空间原理：容器如何访问 worker pod 的资源

**一句话：** enroot 容器**只新建 mount 命名空间**（换 rootfs），网络/IPC/设备视图**全部继承 worker pod**——容器不是隔离单元，只是"换了一套文件系统的进程组"。

**第一层：K8S 把资源交割给 worker pod：**

| 资源 | 交割机制 | 落点 |
|------|----------|------|
| GPU（`/dev/kfd`、renderD） | AMD device plugin | 设备文件 |
| RDMA verbs（uverbs） | rdma-shared-dp | 设备文件 |
| fabric0-7 | Multus host-device 整卡移入 | **pod netns** |
| eth0（pod IP） | Cilium CNI | pod netns |
| NFS `/shared` | kubelet 挂载 | **pod mount ns** |

**第二层：enroot start 只 clone(CLONE_NEWNS)：**

```
enroot start 容器进程 = clone(只用 CLONE_NEWNS)
  ├── 新建 mount ns：squashfs/overlay 作为新 rootfs
  └── 其余全部继承 worker pod：
      netns（eth0 + fabric0-7）、IPC、/dev
```

**唯一例外：NFS——`--container-mounts` 存在的原因。** NFS 是 pod mount ns 里的挂载点，而 enroot 恰好新建了 mount ns——**挂载树被隔离，pod 挂载点默认不可见**。`--container-mounts=/shared:/shared` = enroot 在容器 mount ns 里**显式 bind mount**。

**与 docker 的对照：**

| | docker 容器 | enroot 容器 |
|---|---|---|
| 新建 netns | **默认建** → 要 `--net=host` | **不建** → eth0/fabric 天然共享 |
| 设备 | `--device`/`--gpus` 显式传 | pod 的 /dev 视图直接可见 |
| 设计哲学 | 容器 = **隔离单元** | 容器 = **软件环境**（隔离交给 Slurm cgroup） |

**实证锚点**：POC 7.3 的 `ip -br a`（容器内 eth0 = worker pod IP + fabric0-7 的 fe80 地址与 GID 表一一对应）。

<a id="cj2-5"></a>

### 2.5 两层镜像模型：slurmd 基座与训练容器

**一句话：** 镜像体系分两层——**slurmd pod 基座**（上游 `slurmd-pyxis`，含 slurmd + pyxis + enroot，**不含计算栈**）与**训练容器**（用户以 `--container-image` 指定，ROCm/torch/RCCL/ibverbs 全在这一层）。

| 层 | 镜像 | 装了什么 | 谁决定 |
|----|------|----------|--------|
| **slurmd 基座** | `ghcr.io/slinkyproject/slurmd-pyxis:26.05-ubuntu26.04` | slurmd + pyxis + enroot；**没有 ROCm/torch** | 平台方 |
| **训练容器** | `--container-image=` 指定 | 全部计算与通信栈 | 用户按作业指定 |

**两层镜像由不同组件负责拉取（"谁取"）：**

| | slurmd 基座 | 训练容器 |
|---|---|---|
| 谁取 | **kubelet**（pod 创建时） | **enroot**（作业启动时） |
| 复用 | K8S 管理，pod 重建免拉 | pyxis 按镜像/名字缓存；`--container-name` 同名秒级；`--container-save` 可导出 `.sqsh` 供他节点引用 |

三个实际影响（POC 实测）：① **每节点各取各的**——N 节点 = N 次 20GB；缓解：save/sqsh 跨节点导出。② **首作业冷启动**分钟级，之后缓存秒级。③ 缓存随 **pod 生命周期**（重建清零）。

**与直跑方案的根本区别**：直跑把 ROCm 层叠进 slurmd 镜像（GB 级）；pyxis 的 slurmd 基座只有数百 MB，换软件栈 = 换 `--container-image` 参数、worker 不动。

**对生产**：固定要装的（libionic、工具）固化进训练镜像 Dockerfile——作业用只读容器，零运行时安装。

---

<a id="cj3"></a>

## 3. GPU/RDMA 与隔离

<a id="cj3-1"></a>

### 3.1 AMD GPU 的特殊性

这条路线是 NVIDIA 出品的，但**对 AMD 反而少一个环节**：

1. **NVIDIA 需要"注入"，AMD 本来就不注入**。NVIDIA 的 enroot 要配合容器运行时把宿主机的 `libcuda` 注入容器（驱动用户态必须与内核驱动同版本）；AMD 的设计是 **ROCm 用户态全在镜像里**（`rocm/pytorch` 等自带），宿主机只提供 `amdgpu` 内核驱动 + 设备文件。**enroot 没有 AMD 注入 hook，对 ROCm 镜像是零损耗**（POC 实测：上游 `slurmd-pyxis` 对 ROCm 容器开箱即用）。
2. **设备链路已打通**（POC 实测）：DOKS AMD device plugin 把 `/dev/kfd` + `/dev/dri/renderD*` 交进 slurmd pod；enroot 容器是 slurmd 子进程，设备天然可见。
3. **按作业隔离 GPU 用 AMD 官方配方**：`gres.conf` 加 `Type=rocm File=/dev/dri/renderD128` 设备文件绑定——见 3.3 传导链。
4. **镜像即环境**：ROCm 版本兼容约束从"节点镜像"转移到"用户容器镜像"——镜像里的 ROCm 要与宿主 `amdgpu` 内核驱动兼容。

<a id="cj3-2"></a>

### 3.2 RDMA 设备与网卡怎么传递到容器

**一句话：不需要任何"传递"动作**——K8S 的交割全部发生在 worker pod 层，enroot 容器是 slurmd 的子进程，pod 拿到的 RDMA 双层被容器天然继承。用户态库镜像基本自带，唯一要自己补进镜像的是 MI350X 的 ionic provider（见下）。

**第 1 层：verbs 设备文件（`rdma/fabric*` 资源）**

```
values 申请 rdma/fabric0-7（pod 层）
  → rdma-shared-dp 把 /dev/infiniband/uverbs* 交进 worker pod
  → enroot start 不裁剪 /dev：容器共享 pod 的设备文件
  → 镜像里的 NCCL/RCCL + libibverbs 直接 open() 通信
```

**第 2 层：fabric 网卡（Multus NAD 注解）**

```
values 的 metadata.annotations
  → Multus 在 pod 创建时把 fabric NIC（netdev + ULA 地址）移进 pod netns
  → enroot 不创建新网络命名空间——容器进程就在 slurmd pod 的 netns 里
  → 容器内 ip -br link 直接看到 fabric0-7
```

**用户态：`rocm/pytorch` 镜像自带 ibverbs/rdma-core（POC 实测），唯一例外是 ionic provider**

| 层 | 在哪 | 谁负责 |
|----|------|--------|
| `amdgpu` 内核驱动 | 宿主机 | DO 节点镜像 |
| GPU/RDMA 设备文件 + fabric NIC | worker pod | values（device plugin + Multus） |
| ROCm 用户态 | **容器镜像** | `rocm/pytorch` 自带 |
| ibverbs/rdma-core | **容器镜像** | `rocm/pytorch` 自带（POC 实测） |
| **ionic provider（`libionic1`）** | **容器镜像** | ⚠️ **MI350X 唯一例外**：标准源没有，需按 NIC 固件版本装进训练镜像层；漏装不报错——NCCL **静默回退 TCP** |

**按作业隔离**：NIC 是 pod 级（同节点并行作业共享全部 8 张）；GPU 有 per-job 隔离（gres `File=`，见 3.3）。`rdma/fabric*` 的申请粒度也是 pod 级。

**验证命令（POC 7.2 全部通过）：**

``` bash
srun -p <分区> --container-image=<镜像> ibv_devinfo -l        # 8 HCAs
srun -p <分区> --container-image=<镜像> ls /dev/infiniband     # uverbs*
srun -p <分区> --container-image=<镜像> ip -br link           # fabric0-7 UP
```

<a id="cj3-3"></a>

### 3.3 per-job GPU 隔离的传导链

**一句话：** gres.conf 是 Slurm 的文件，enroot 不读它——隔离靠 Slurm 把分配结果翻译成 env，容器内的 ROCm 读 env 做过滤。

```
gres.conf（NodeName=... Type=rocm File=/dev/dri/renderD128..184）
   │
   ▼  唯一读者：Slurm
   │   记账调度 + 按 File= 选设备 + 把分配结果翻译成 env
   ▼
 作业环境变量：CUDA_VISIBLE_DEVICES / ROCR_VISIBLE_DEVICES
   │
   ▼  pyxis / enroot：只是"带着 env 起容器"——不解析内容
   ▼
 ROCm 用户态（容器镜像里）：读 env → 过滤枚举 → torch 只见分到的卡
```

| 组件 | 读 gres.conf？ | 它做什么 |
|------|---------------|----------|
| Slurm | **是（唯一读者）** | 记账、设备分配、翻译成 env |
| pyxis | 否 | 转发参数、调 enroot |
| enroot | 否 | 文件系统 + 进程 + 命名空间 |
| ROCm | 否 | 读 env 做过滤 |

**三层隔离模型**（从软到硬）：

| 层 | 机制 | 对 root 进程有效？ |
|----|------|-------------------|
| ① **env 过滤**（默认状态） | Slurm 设 `CUDA_/ROCR_VISIBLE_DEVICES` | ❌ 可清掉 env 绕过 |
| ② **可见性裁剪** | `ENROOT_RESTRICT_DEV=y`（最小 /dev） | ❌ root 可 mknod 绕过；**且 POC 实测在 pod 语境不可用**（enroot 设备钩子缺 /dev/log，容器启动失败） |
| ③ **cgroup 设备约束** | `ConstrainDevices=yes`（内核级 eBPF） | ✅ **唯一硬路径** |

**生产结论**：单管理员/可信用户 = 默认 env 过滤够用；**多用户/不可信场景 = 必配 `ConstrainDevices=yes`**。

---

<a id="cj4"></a>

## 参考文献

| 来源 | 链接 | 内容 |
|------|------|------|
| Pyxis（NVIDIA，SPANK 插件） | https://github.com/NVIDIA/pyxis | 参数定义、SPANK 三上下文、缓存机制 |
| Enroot（NVIDIA，daemonless 运行时） | https://github.com/NVIDIA/enroot | 三步流程、`ENROOT_*` 环境变量表、设计决策 |
| AMD 官方指南：Enroot/Pyxis 跑 ROCm 容器 | https://instinct.docs.amd.com/projects/container-toolkit/en/latest/container-runtime/enroot-pyxis-installation.html | gres 配方（`Type=rocm File=`）、设备级隔离、AMD 侧权威背书 |
| Slinky 上游 pyxis 文档 | https://github.com/SlinkyProject/slurm-operator/blob/main/docs/usage/pyxis.md | values 配置方式（plugstack.conf、pyxis 镜像、login 特权） |

---

> **本文定位**：原理与方案文档（概念、机制、对照）。全部实操步骤、命令与实测结果在 `containerized-jobs-poc.md`（POC 已于 2026-12-27 完成，busbw 367/337 GiB/s）。

[↑ 回到目录](#top)
