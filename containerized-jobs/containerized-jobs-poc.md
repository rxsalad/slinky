<a id="top"></a>

# 容器作业 POC：Pyxis + Enroot 实验验证

> [English version](containerized-jobs-poc-en.md) · 本文是 [containerized-jobs-concepts.md](containerized-jobs-concepts.md) 的实操验证记录：概念与方案见彼文，本文只写步骤、命令、实测结果。实验用脚本与 YAML 一律在本目录（`README.md` 有全目录说明；子目录 `access/`、`storage/`、`rdma/`、`mariadb/`、`test-pods/`、`rx-pyxis/`）；本文的命令均以**本目录为工作目录**；"推断""未实测"表示未在本集群验证。
>
> **⚠️ 仅为 POC，不面向生产。** 未加固的面：节点 SSH 全网开放、无 NetworkPolicy、root 作业、GPU 作业间隔离仅靠环境变量过滤（进程可绕过，未启用内核级设备访问控制）、数据库/控制器单副本、单 root 用户。生产前须过 9.4 节的部署清单。
>
> slurmd 的 **privileged 容器是 operator 代码写死的架构约束**（Slurm cgroup 管理 + enroot 挂载），不可关也无需视为安全缺陷——上游 [issue #238](https://github.com/SlinkyProject/slurm-operator/issues/238) 已请求支持非特权模式，尚未实现（v1.2/v1.3 均无配置项）。特权容器不可接受时，可评估同一 Slinky 项目的 `slurm-bridge`（工作负载为普通 K8S Pod，无嵌套特权）。
>
> **实验环境**：实验室只有 **2 台 MI325X×8（fabric）+ 1 台 MI350X×8（fabric）**，无更多 GPU 节点可用；**无 NFS 服务**，采用单独 Droplet 模拟（第 2 章）。**RDMA 网络和存储均为实验室环境，非生产级**——fabric 交换网、NFS server、MariaDB 均未做高可用、冗余或性能调优。实验规模、MI350X 跨节点测试（无法做）、多用户验证等均受此限制。
>
> **环境**：专用集群 `rs-slinky-poc`（sfo2，2026-12-26 创建，第 1 章），实验结束整集群销毁。

## 目录

- **[0. 方案总结](#poc0)**
- **[1. 前置：集群 rs-slinky-poc](#poc1)**
  - [1.1 创建集群](#poc1-1) · [1.2 集群访问](#poc1-2) · [1.3 GPU 交付](#poc1-3)
  - [1.4 节点网络与 RDMA NIC](#poc1-4) · [1.5 节点 SSH](#poc1-5) · [1.6 节点工具：amd-smi](#poc1-6)
- **[2. 共享存储：NFS](#poc2)**
- **[3. RDMA NIC 配置](#poc3)**
  - [3.1 Multus](#poc3-1) · [3.2 rail 映射](#poc3-2) · [3.3 NAD](#poc3-3)
- **[4. 测试 server pod：全链路访问验证](#poc4)**
  - [4.1 部署](#poc4-1) · [4.2 基础测试](#poc4-2) · [4.3 libionic 修复](#poc4-3) · [4.4 注意点](#poc4-4)
- **[5. MariaDB](#poc5)**
- **[6. 部署实施：pyxis NodeSet + 分区](#poc6)**
  - [6.1 部署方案](#poc6-1) · [6.2 部署步骤](#poc6-2)
  - [6.2.1 operator](#poc6-2-1) · [6.2.2 前置](#poc6-2-2) · [6.2.3 slurm chart](#poc6-2-3)
- **[7. pyxis 容器作业：功能、性能与隔离](#poc7)**
  - [7.1 基本作业](#poc7-1) · [7.2 全要素](#poc7-2) · [7.3 进入容器](#poc7-3)
  - [7.4 单节点 AllReduce](#poc7-4) · [7.5 GPU 隔离](#poc7-5) · [7.6 ENROOT_RESTRICT_DEV](#poc7-6)
- **[8. 跨节点 16-GPU AllReduce：GPU Direct RDMA](#poc8)**
- **[9. 结论](#poc9)**
  - [9.1 总结论](#poc9-1) · [9.2 核心数字](#poc9-2) · [9.3 新发现](#poc9-3)
  - [9.4 生产清单](#poc9-4) · [9.5 未测](#poc9-5) · [9.6 环境处置](#poc9-6)
- **[附录：集群资源全貌](#appendix)**

---

<a id="poc0"></a>

## 0. 方案总结

**一句话**：用户提交普通 sbatch/srun 作业加一个 `--container-image` 参数，作业就运行在该容器里；容器是 slurmd 的**普通子进程**，没有 daemon，Slurm 的调度/cgroup/记账对它完全有效，GPU Direct RDMA 性能不打折。

**每个资源由谁交割**（理解整个方案的钥匙）：

| 资源 | 交割者 | 机制 | 章节 |
|------|--------|------|------|
| **GPU** | DOKS AMD device plugin | K8S 资源 `amd.com/gpu: 8` → `/dev/kfd` + `renderD128..184` 交进 worker pod | 1.3 |
| **RDMA verbs 设备** | rdma-shared device plugin | K8S 资源 `rdma/fabric0-7: 100` → `/dev/infiniband/uverbs*` 交进 worker pod | 1.4 |
| **fabric 网卡** | Multus + host-device CNI | pod 注解引用 NAD → 整张网卡（netdev + fe80 地址）从宿主机**移进** worker pod 的 netns | 3.1-3.3 |
| **NFS 共享存储** | kubelet 原生 nfs 卷或 CSI 插件 | PV/PVC → pod 内可见；容器内需 `--container-mounts`。原生卷（本 POC 用）简单无额外组件；CSI（如 `csi-driver-nfs`）支持动态供给/快照但多一层 | 2 |
| **训练容器镜像** | pyxis + enroot | sbatch/srun 的 `--container-image` → pyxis 调 enroot 从 registry 拉取并转为 squashfs → 作为 slurmd 子进程启动 | 6-8 |
| **Slurm 集群** | slurm-operator + slurm chart | CR → operator 造 pod（controller/accounting/restapi/login/worker） | 6 |
| **记账** | mariadb-operator | MariaDB 实例 + `accounting.storageConfig` 指向 | 5 |

**两层共享**（enroot 容器只换 rootfs，其余全部继承 worker pod）：

| 共享什么 | 怎么共享 | 为什么能共享 |
|----------|----------|-------------|
| GPU/RDMA 设备文件 | 容器继承 worker pod 的 `/dev` 视图 | enroot 只新建 mount ns，不建设备 ns |
| fabric 网卡 + eth0 | 容器继承 worker pod 的 netns | enroot 不建网络 ns |
| `/dev/shm` | 容器继承 worker pod 的 IPC ns | enroot 不建 IPC ns |
| `/shared`（NFS） | `--container-mounts` 显式 bind mount | mount ns 隔离——这是**唯一**需要显式指定的资源 |

**性能基线**：MI350X 单节点 8-GPU AllReduce **367 GiB/s**、MI325X 跨两节点 16-GPU **337 GiB/s（GPU Direct RDMA over fabric）**——容器不是性能边界。

---

<a id="poc1"></a>

## 1. 前置：集群 rs-slinky-poc

<a id="poc1-1"></a>

### 1.1 创建集群

创建命令（2026-12-26，耗时 12m31s，ID `65d3ecc4-...-c1d0e8bb1c21`）：

``` bash
doctl kubernetes cluster create rs-slinky-poc \
  --region sfo2 \
  --version 1.37.2-do.4 \
  --node-pool "name=rs-cpu-pool;size=s-4vcpu-16gb-320gb-intel;count=2" \
  --node-pool "name=rs-mi325x8-pool;size=gpu-mi325x8-2048gb-fabric-contracted;count=2" \
  --node-pool "name=rs-mi350x8-pool;size=gpu-mi350x8-2304gb-fabric-contracted;count=1" \
  --tag "rs-test"
```

| 池 | 节点 | 用途 |
|----|------|------|
| rs-cpu-pool | 2 × s-4vcpu-16gb | 管理面 |
| rs-mi325x8-pool | 2 × MI325X×8 fabric | **同型双节点**，可做跨节点 RDMA 对照 |
| rs-mi350x8-pool | 1 × MI350X×8 fabric | NIC 供应商与 325 不同（1.4）；设备布局与 325 一致（3.2） |

**K8S `1.37.2-do.4`** ✅：本 POC 部署 **Slinky（Slurm on Kubernetes）**，两个配套 chart——`slurm-operator`（operator + CRD）与 `slurm`（values 渲染成 CR），**均 1.2.4**。上游矩阵声明 1.2.X 支持 K8S 1.35–1.37；**安装级与 CR 实例级首验均已过**（6.2.1/6.2.3）。

节点：Debian 13、内核 `6.12.122+deb13-amd64`；GPU 节点标签 `gpu-brand=amd`、`gpu-model=mi325x|mi350x`、`amd.com/gpu=8`（label），污点 `amd.com/gpu:NoSchedule`。5 节点全部 Ready。

<a id="poc1-2"></a>

### 1.2 集群访问

独立 kubeconfig，不动全局配置：

``` bash
doctl kubernetes cluster kubeconfig show rs-slinky-poc > ~/.kube/rs-slinky-poc.yaml
export KUBECONFIG=~/.kube/rs-slinky-poc.yaml     # 不跨会话持久
```

⚠️ 实测：新版 `doctl create/update` 会**自动**把凭据合并进 `~/.kube/config` 并切换全局上下文。

<a id="poc1-3"></a>

### 1.3 GPU 交付：启用 AMD device plugin

DOKS 1.37 起 GPU 交付为可选插件：默认不装——`amd.com/gpu` 为 `<none>`。二选一：`amd_gpu_device_plugin`（扩展资源）或 `amd_gpu_dra_driver`（DRA），**互斥**。选 **device plugin**：Slinky values 用 `amd.com/gpu: 8` 扩展资源语义（DRA 需 ResourceClaim，chart 1.2.4 不支持，推断）。

``` bash
doctl kubernetes cluster update rs-slinky-poc --enable-amd-gpu-device-plugin
# 数十秒后三个 GPU 节点 allocatable 均 amd.com/gpu=8（实测）
```

<a id="poc1-4"></a>

### 1.4 节点网络与 RDMA NIC 现状

**DOKS worker node（宿主机）网络接口**（SSH 到节点上看到的，两类节点布局一致）：

| 接口 | 网络 | IP | MTU | 用途 |
|------|------|-----|-----|------|
| **eth0** | 公网 | `64.227.53.18/20`（[每次重建变化]） | 1500 | SSH 管理、apt/docker 拉取 |
| **eth1** | VPC 内网 | `10.120.0.12/20` | 1500 | 节点间 VPC 流量：NFS（`10.120.0.4`）、Cilium overlay 底层 |
| **fabric0-7** | RDMA rail | 无 IPv4，仅 `fe80::` | **4200** | 400G GPU Direct RDMA——由 Multus 移进 worker pod，宿主机上不常驻 |

**RDMA NIC 两型对比：**

| | MI325X ×2 | MI350X |
|---|---|---|
| 网卡/driver | **Mellanox mlx5** | **ionic 驱动**（AMD Pensando） |
| 内核 RDMA 设备 | uverbs0-7、`/sys/class/infiniband/mlx5_0-7` 正常 | uverbs0-7、`/sys/class/infiniband/ionic_0-7` 正常 |
| 用户态 verbs | 标准包自带 `libmlx5`——开箱可用 | **容器层需另装 `libionic1`**（见 4.3）——宿主机内核设备完好 |

**RDMA 设备交付**：DOKS 在 fabric 节点**预装** rdma-shared device plugin（附录 daemonset `rdma-shared-dp-ds`，node selector `is-gpu-fabric-connected=true`），把节点的 uverbs 设备以 K8S 扩展资源 `rdma/fabric0-7: 100` 交付给 pod——与 1.3 的 GPU device plugin 同机制。fabric **网卡**则不走 device plugin，由 Multus 整卡移入（第 3 章）。

<a id="poc1-5"></a>

### 1.5 节点 SSH 访问

全部节点 root `authorized_keys` 注入公钥（DaemonSet 常驻；实测 5/5 `pubkey installed`）：

``` bash
kubectl -n kube-system create configmap ssh-authorized-keys --from-file=authorized_keys=$HOME/.ssh/pk.pub   # DaemonSet 读这份
kubectl create configmap ssh-authorized-keys --from-file=authorized_keys=$HOME/.ssh/pk.pub                 # default ns 备份（可选）
kubectl apply -f access/ssh-key-installer.yaml
```

节点公网 IP（[每次重建变化]，重查 `doctl compute droplet list`）：

| 节点 | 公网 IP | SSH 实测 |
|------|---------|----------|
| rs-mi325x8-pool-3l0ym0 | 64.227.53.18 | ✓ `/dev/kfd` + card 齐全 |
| rs-mi325x8-pool-3l0ym1 | 165.227.31.80 | 同池同型 |
| rs-mi350x8-pool-3l0ymz | 167.172.115.122 | ✓ 64 个 `renderD`（见 3.2） |
| rs-cpu-pool-3l0ymd/mv | 64.227.91.105 / 64.225.116.97 | — |

<a id="poc1-6"></a>

### 1.6 节点工具：amd-smi 安装

**为什么需要手动装**：DOKS 的 `gpu-amd` 节点镜像为减重不预装 amd-smi。注意：**`rocm/pytorch` 等容器镜像自带 amd-smi**——作业容器内开箱可用，本节装的是**节点侧**（SSH 排障用）副本。

2026-12-26 在 3 个 GPU 节点完成（依赖只有内核驱动 + 自带库，**不依赖 ROCm 用户态**；节点重建即丢）：

``` bash
NODE=<GPU节点公网IP>
ssh root@$NODE 'cd /tmp && \
  curl -sO https://repo.radeon.com/rocm/apt/7.2.2/pool/main/r/rocm-core/rocm-core_7.2.2.70202-86~24.04_amd64.deb && \
  curl -sO https://repo.radeon.com/rocm/apt/7.2.2/pool/main/a/amd-smi-lib/amd-smi-lib_26.2.2.70202-86~24.04_amd64.deb'
ssh root@$NODE 'dpkg -i /tmp/rocm-core_*.deb && dpkg -i /tmp/amd-smi-lib_*.deb; apt --fix-broken install -y'
ssh root@$NODE 'apt-get install -y libdrm-amdgpu1'    # 缺它 BDF 静默变 0000:00:00.0
ssh root@$NODE 'ln -sf /opt/rocm/bin/amd-smi /usr/local/bin/amd-smi && rm -f /tmp/*.deb'
```

实测（3 节点一致）：`AMDSMI Tool: 26.2.2 | amdgpu version: 6.19.14.31400000`；每节点 8 卡，BDF `0000:83..bb` 正常，**MI350X 同样 8 卡正常枚举**。

> **`ROCm version: 7.2.2` ≠ 装了 ROCm**：该行读的是 `rocm-core` 元数据包写入的 `/opt/rocm/.info/version`——记账字符串；节点实测 ROCm 计算库 **0 个**——计算栈只能来自容器镜像。

[↑ 回到目录](#top)

---

<a id="poc2"></a>

## 2. 共享存储：NFS rs-sfo2-store

**背景**：POC 实验环境（sfo2）没有可用的 NFS 服务，而共享存储是 Slurm 集群的必需品（login/worker 的 `/shared`）。因此单独创建了一台 droplet `rs-sfo2-store` 作为 NFS server，与集群同 VPC。该 droplet **独立于 K8S 集群**——集群销毁后它继续运行。

**接入（2026-12-26 完成并验证）**：原生 nfs 卷（无 CSI 驱动），三件套 YAML：

| 文件 | 内容 | 实测 |
|------|------|------|
| `storage/nfs-common-installer.yaml` | DaemonSet 自动装 `nfs-common` | 5/5 installed |
| `storage/nfs-store-pv.yaml` | PV `nfs-store`（280Gi / RWX / Retain）+ PVC（default ns） | 双 **Bound** |
| `storage/nfs-test.yaml` | 验证 pod（CPU + GPU 各一） | 3 pod 全 Ready |

``` bash
kubectl apply -f storage/nfs-common-installer.yaml
kubectl apply -f storage/nfs-store-pv.yaml
kubectl apply -f storage/nfs-test.yaml            # 用完即删
```

验证（实测全过）：**三类节点全部挂载成功**；写立即可见；执行位可用；挂载参数核对（`nfs4 vers=4.1, hard, tcp, timeo=150`）。

注意：PVC 归属 default ns——Slurm 集群（自己的 ns）需**另建一对 PV/PVC**（一个 PV 只绑一个 PVC）。

[↑ 回到目录](#top)

---

<a id="poc3"></a>

## 3. RDMA NIC 配置

本章目标：fabric NIC 直通进 pod 的配置链路（Multus → NAD）及两型差异处理。

<a id="poc3-1"></a>

### 3.1 Multus 安装（✅）

CNI 元插件——pod 注解引用 NAD 的前置依赖（无 Multus CRD 时注解**静默不生效**）：

``` bash
kubectl apply -f https://raw.githubusercontent.com/k8snetworkplumbingwg/multus-cni/master/deployments/multus-daemonset-thick.yml
```

实测：**5/5 Running**；CRD 已创建；`clusterNetwork` 指向 Cilium——叠加不影响现有网络。集群重建需重新 apply。

<a id="poc3-2"></a>

### 3.2 NIC 盘点与 rail 映射（✅）

**rail 映射：两型节点布局完全一致，`GPU_i ↔ fabric_i` 一一对应**：

| GPU | BDF | rail NIC | NIC PCI | NUMA |
|---|---|---|---|---|
| GPU 0 | 0000:83:00.0 | fabric0 | 0000:84:00.0 | 0 |
| GPU 1 | 0000:8b:00.0 | fabric1 | 0000:8c:00.0 | 0 |
| GPU 2 | 0000:93:00.0 | fabric2 | 0000:94:00.0 | 0 |
| GPU 3 | 0000:9b:00.0 | fabric3 | 0000:9c:00.0 | 0 |
| GPU 4 | 0000:a3:00.0 | fabric4 | 0000:a4:00.0 | 1 |
| GPU 5 | 0000:ab:00.0 | fabric5 | 0000:ac:00.0 | 1 |
| GPU 6 | 0000:b3:00.0 | fabric6 | 0000:b4:00.0 | 1 |
| GPU 7 | 0000:bb:00.0 | fabric7 | 0000:bc:00.0 | 1 |

**render 节点盘点（"64 vs 8"的答案）**：宿主机都是 **64 个 renderD**——每 GPU 暴露 8 个：**1 个主节点**（renderD128/136/.../184，步长 8）+ 7 个 `amdgpu_xcp_N` 分区节点。Pod 内只见 8 个 = **device plugin 只交割主节点**。**gres.conf 的 `File=` 写 8 个主节点路径**。

<a id="poc3-3"></a>

### 3.3 NAD 创建（✅）

8 个 NAD、default ns、`host-device` 插件（把宿主机 fabric 口整个移进 pod 网络栈）：

``` bash
kubectl apply -f rdma/network-attachments.yaml
kubectl get network-attachment-definitions.k8s.cni.cncf.io     # → roce-net-fabric0~7
```

实测：pod 内 **fabric0-7 全部出现、UP、MTU 4200**；pod 运行时宿主机 fabric 口 = 0，pod 删除后归还。

注意：**Slurm 集群的 pod 在自己的 ns**，注解必须带 `default/` 前缀。

[↑ 回到目录](#top)

---

<a id="poc4"></a>

## 4. 测试 server pod：全链路访问验证

在两类 GPU 节点上各运行 test server pod，验证 pod 内 **GPU 计算、RDMA 设备、fabric 网卡、NFS** 四要素全部可访问——第 3 章的端到端验收。

<a id="poc4-1"></a>

### 4.1 部署结构与结果

`test-pods/mi325x8-server.yaml` / `mi350x8-server.yaml`：

| 项 | mi325x8-server | mi350x8-server |
|----|----------------|----------------|
| 副本 | **2**（满配自动各占一台） | **1** |
| 镜像 | `rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0` | 同左 |
| 启动脚本 | 装 RDMA/网络工具 → sleep | 同左 **+ `libionic1`**（4.3）→ sleep |
| GPU/RDMA | `amd.com/gpu: 8` + `rdma/fabric0-7: 100` | 同 |
| 卷 | `/workspace/nfs` + HF 缓存 + `/dev/shm` 64G | 同 |

部署结果：3 pod 全 Running、恰好各占一个 GPU 节点。**验证后已删除**；yaml 保留可重建。

<a id="poc4-2"></a>

### 4.2 基础测试（✅ 全过）

| 检查 | MI325X ×2 | MI350X |
|------|-----------|--------|
| **GPU 计算**（每卡 512² matmul） | **8/8 OK**，cap (9,4) | **8/8 OK**，cap **(9,5)=gfx950** |
| **verbs HCA** | **8 个（mlx5_0-7）** | **8 个（ionic_0-7）**——装 `libionic1` 后，Active 400 Gb/s |
| **fabric 网卡** | 8 口 UP、MTU 4200 | 同 |
| **跨节点连通** | rail 对 rail 全通（RTT 0.09-0.12 ms） | 同 |
| **NFS / shm** | ✓ / ✓ | 同 |

**结论：两类 GPU 节点，pod 内四要素全部可访问**，且 pod 重建自动恢复全链路（4.3 实测）。

<a id="poc4-3"></a>

### 4.3 MI350X：libionic provider 修复

**现象**：MI350X 的 `ibv_devinfo -l` 报 **0 HCAs**——但 uverbs 设备文件齐全、fabric ping 全通。

**根因**：RDMA verbs 内核态/用户态**成对**——内核设备完好，但 Ubuntu 标准 `ibverbs-providers` 包**没有 ionic**。

**修复**（AMD 官方 `amdainic` 仓，版本按 driver/固件选）：

``` bash
ETHTOOL_FW=$(ethtool -i fabric0 | awk '/firmware-version/{print $2}')   # 本节点实测 1.117.5-a-196
mkdir -p /etc/apt/keyrings
[ -f /etc/apt/keyrings/rocm.gpg ] || curl -fsSL https://repo.radeon.com/rocm/rocm.gpg.key | gpg --dearmor -o /etc/apt/keyrings/rocm.gpg
echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/rocm.gpg] https://repo.radeon.com/amdainic/pensando/ubuntu/${ETHTOOL_FW} noble main" > /etc/apt/sources.list.d/ainic.list
apt-get update -qq && apt-get install -y -qq libionic1
```

结果：`ibv_devinfo -l` → **8 HCAs（ionic_0-7）**；`ibstat ionic_0` → **Active、400 Gb/s**。MI325X 不需要此步。

**对第 6 章的输入**：pyxis 生产路径把 libionic 装进**训练容器镜像层**。⚠️ 漏装症状不是报错——NCCL/RCCL **静默回退 TCP**。

<a id="poc4-4"></a>

### 4.4 操作注意点

1. **ReplicaSet 模板变更不滚动存量 pod**——"apply → 删 pod"两步。
2. **无 readinessProbe**："Ready" ≠ "工具就绪"，探测 `command -v ibv_devinfo`。
3. iputils ping 输出 `rtt min/avg/max/mdev`，脚本解析别按"X avg"取值。

[↑ 回到目录](#top)

---

<a id="poc5"></a>

## 5. MariaDB（Slurm 记账数据库）

**部署（2026-12-27 完成）。** 数据库层住 `mariadb` ns。单实例 MariaDB 11.8（实测 **11.8.10**），数据 10Gi 块存储（Retain）。名称/库名/用户/Secret 与 slurm chart 缺省一致。

``` bash
helm repo add mariadb-operator https://helm.mariadb.com/mariadb-operator && helm repo update mariadb-operator
helm install mariadb-operator-crds mariadb-operator/mariadb-operator-crds --version 26.10.2 --namespace mariadb --create-namespace
helm install mariadb-operator mariadb-operator/mariadb-operator --version 26.10.2 --namespace mariadb
kubectl -n mariadb rollout status deploy --timeout=180s
kubectl apply -f mariadb/mariadb.yaml
kubectl -n mariadb wait --for=condition=Ready pod/mariadb-0 --timeout=300s   # ⚠️ CR 刚建时 pod 未出——先确认 pod 已创建
```

| 检查 | 结果 |
|------|------|
| operator | 3 pod Running（自带证书链） |
| `MariaDB` CR | **READY=True** |
| 客户端测试 | slurm 用户登录 ✓、建/插/查/删表 ✓ |
| myCnf | buffer_pool=256M ✓ |

注意：单实例无备份无 HA。**对第 6 章的两个前置**：密码 Secret **重建式复制**进集群 ns；host 用 FQDN `mariadb.mariadb.svc`。

[↑ 回到目录](#top)

---

<a id="poc6"></a>

## 6. 部署实施：pyxis NodeSet + 分区

**决策**：拓扑 = **双 NodeSet：`mi325x8` ×2 + `mi350x8` ×1**（命名含卡数）。镜像策略：**上游 `slurmd-pyxis`/`login-pyxis` 直接用**。

<a id="poc6-1"></a>

### 6.1 部署方案

| 项 | 方案 |
|----|------|
| 集群命名 | release = clusterName = ns = `rx-pyxis` |
| NodeSet | `mi325x8` ×2 + `mi350x8` ×1；分区同名 + 默认 `all` |
| 镜像 | 上游 `slurmd-pyxis:26.05-ubuntu26.04` / `login-pyxis` |
| login | `privileged: true` + SSH overlay（LB 限源） |
| gres.conf | `NodeName=<set>-[0-9] Type=<机型> File=renderD128..184` × 2 行 |
| 记账 | 第 5 章 MariaDB（FQDN + Secret 复制） |
| 共享存储 | PV/PVC `nfs-store-rx-pyxis`（同 server 不同名） |
| RDMA | `rdma/fabric0-7: 100` 满配 + Multus 注解（**带 `default/` 前缀**） |
| 训练容器镜像 | `rocm/pytorch:rocm10.2.0` + libionic 层 |

<a id="poc6-2"></a>

### 6.2 部署步骤

<a id="poc6-2-1"></a>

#### 6.2.1 cert-manager + slurm-operator（K8S 1.37 首验通过）

``` bash
kubectl create namespace slinky
helm install cert-manager oci://quay.io/jetstack/charts/cert-manager \
  --namespace cert-manager --create-namespace --set crds.enabled=true
kubectl -n cert-manager rollout status deploy --timeout=180s
helm install slurm-operator oci://ghcr.io/slinkyproject/charts/slurm-operator \
  --version 1.2.4 --set crds.enabled=true --namespace slinky
kubectl -n slinky rollout status deploy --timeout=180s
```

| 检查 | 结果 |
|------|------|
| cert-manager | v1.22.0，3 pod Running |
| slurm-operator | 1.2.4，2 pod Running |
| CRD | slinky 6 + cert-manager 6 |
| webhook 证书链 | 全 READY=True |
| operator 日志 | 四组 controller 正常启动 |

<a id="poc6-2-2"></a>

#### 6.2.2 rx-pyxis 前置

``` bash
kubectl create namespace rx-pyxis
kubectl -n rx-pyxis create secret generic mariadb-password \
  --from-literal=password="$(kubectl -n mariadb get secret mariadb-password -o jsonpath='{.data.password}' | base64 -d)"
kubectl -n rx-pyxis create configmap slurm-ssh-keys --from-file=authorized_keys=$HOME/.ssh/pk.pub
kubectl apply -f rx-pyxis/nfs-store-rx-pyxis.yaml
```

实测：ns、Secret + CM、PV/PVC 双 **Bound**。

<a id="poc6-2-3"></a>

#### 6.2.3 slurm chart + pyxis NodeSet（部署级验收全过）

``` bash
helm install rx-pyxis oci://ghcr.io/slinkyproject/charts/slurm --version 1.2.4 \
  --namespace rx-pyxis \
  -f rx-pyxis/slurm-values.yaml -f rx-pyxis/slurm-values-ssh.yaml
```

**验收（2026-12-27 实测全过）**——7 pod 全 Running：

| 验收项 | 结果 |
|--------|------|
| pod 分布 | 3 worker 各占一台 GPU 节点 |
| 资源记账 | 每节点 GPU 8/8、rdma 100/100 全给 worker |
| worker 内部 | `/dev/kfd` ✓、uverbs 8 ✓、fabric 8 口 UP、`/dev/shm` 64G、`/shared` NFS ✓ |
| **NIC 从 host 移除** | 三节点宿主 fabric netdev = 0 |
| Slurm | `sacctmgr` 注册 rx-pyxis；`srun -N3 hostname` 三节点 COMPLETED |
| Gres 视图 | `gpu:mi325x:8` ×2 + `gpu:mi350x:8` ×1，全 idle |

``` text
$ kubectl -n rx-pyxis get pods -o wide
rx-pyxis-slurm-controller-0    2/2  Running  rs-cpu-pool-3l0ymd
rx-pyxis-slurm-accounting-0    1/1  Running  rs-cpu-pool-3l0ymv
rx-pyxis-slurm-worker-mi325x8-0  2/2  Running  rs-mi325x8-pool-3l0ym1
rx-pyxis-slurm-worker-mi325x8-1  2/2  Running  rs-mi325x8-pool-3l0ym0
rx-pyxis-slurm-worker-mi350x8-0  2/2  Running  rs-mi350x8-pool-3l0ymz
（+ restapi、login 各 1）

$ sinfo -o "%N %.10P %.5a %.5c %.9m %.14G %.5t"
mi325x8-[0-1]  mi325x8  up  160  1290086  gpu:mi325x:8  idle
mi350x8-0      mi350x8  up  192  2064221  gpu:mi350x:8  idle
```

运行态存档在 `rx-pyxis/runtime/`（仅供查看，不要 apply）。

**两个发现：**

1. **启动竞态**：operator 在 slurmrestd 未监听时建 worker（`connection refused`），就绪后自动重试成功——非故障；判就绪以 **NodeSet READY 列**为准。
2. **rdma capacity 归零**：NIC 移入 worker 后 rdma-shared-dp 匹配不到设备 → capacity 变 0。worker 重建依赖"NIC 归还 → 插件重枚举 → 再调度"时序。

**进入 worker pod：** `kubectl exec -it <pod> -c slurmd -- bash`（**`-c slurmd` 必带**）；或 `srun -w <节点> --pty bash`。

[↑ 回到目录](#top)

---

<a id="poc7"></a>

## 7. pyxis 容器作业：功能、性能与隔离

**口径**：本章在 mi350x8 上；srun/sbatch 一律从 **login** 发（controller 里没有 `--container-image`）。

<a id="poc7-1"></a>

### 7.1 基本容器作业（✅）

``` bash
srun -p mi350x8 --gres=gpu:8 \
  --container-image=docker://rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0 \
  bash -c "amd-smi"
```

首跑 4m29s（import 20GB → amd-smi 列 **8 张 GPU**，BDF 与 3.2 逐一吻合）。

**容器持久化语义与复用：**

| 操作 | 行为 |
|------|------|
| 无 `--container-name` | 作业结束即删——每次都重新 import |
| **`--container-name=<名>`** | 首次 import + 保存 → 后续同名**秒级 load** |
| 同 pod 重导 | **~40s**（中间层在 pod 可写层） |
| **`--container-save=/shared/<名>.sqsh`** | 导出一次 → 他节点引用 `.sqsh`——**20GB×N 下载 → 1 次** |

留存有效期 = **pod 生命周期**。

**结论**：上游 `slurmd-pyxis` 对 ROCm 容器**开箱即用，零自建**。

<a id="poc7-2"></a>

### 7.2 全要素验证（✅）

脚本 `rx-pyxis/test/7_2.sh`（自含式：安装+验证一体）。

``` bash
# ① 上 /shared → ② 运行（login 内）：
srun -p mi350x8 --gres=gpu:8 \
  --container-name=rocm-pt --container-writable --container-mounts=/shared:/shared \
  --container-image=docker://rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0 \
  bash /shared/pyxis-test/7_2.sh
```

**结果：**

``` text
== 2. GPU:   GPUs: 8   matmul OK on 8/8, cap (9,5)
== 3. RDMA:  uverbs: 8   8 HCAs: ionic_0-7   ionic_0: Active, 400 Gb/s
== 4. NIC:   fabric: 8 口, MTU 4200
== 5. NFS:   写读删 OK
```

**语义发现：**

- **容器 rootfs 默认只读**——`--container-writable` 才能装包。**name + writable = 修改留存**（实测：上作业装的工具，本作业未重装全可用）。
- `--container-mounts=/shared:/shared` 必带——容器不继承 pod 卷。

**结论**：容器内 RDMA 视图与直跑完全一致——enroot 继承命名空间的理论推断全部证实。

<a id="poc7-3"></a>

### 7.3 进入容器手工验证

**首选：`srun --pty bash`**——一行直接拿到容器内交互 shell（exit 释放）：

``` bash
srun -p mi350x8 --gres=gpu:1 \
  --container-name=rocm-pt --container-writable --container-mounts=/shared:/shared \
  --container-image=docker://rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0 \
  --pty bash
```

**进入后要不要装软件：**

| 进入方式 | 要装吗 |
|----------|--------|
| name + writable | **不用**（之前装的还在） |
| 全新容器（无 name） | **要**（跑 `7_2.sh`） |
| worker pod 重建后 | **要**（留存随 pod 清零） |

torch / ROCm / amd-smi **永远不用装**（镜像自带）。

**Pod 内网络接口**（`ip -br a`，与节点侧是两层）：

| 接口 | 来源 | IP |
|--------|------|-----|
| **eth0** | Cilium veth 对 | `10.152.x.x/32`（pod IP）——所有 pod 流量都走它 |
| **fabric0-7** | Multus host-device 移入 | 仅 `fe80::`——RDMA 专用口 |

**手工验证发现（5 个数据点）：**

1. `amd-smi` 裸命令即出全 GPU 表（无需参数）
2. MI350X 以 VF + SPX/NPS1 分区模式呈现（每卡 288GB）
3. `rdma link`：`ionic_i ↔ fabric_i` 1:1 映射——3.2 rail 映射在 RDMA 层的佐证
4. 8 个 RoCE v2 GID（fe80:: 链路本地）——与 mlx5 跨厂商同形态
5. 容器网络栈 = pod netns 完整继承——enroot 不建新网络命名空间

**备选（常驻作业 + nsenter）：**

``` bash
sbatch -p mi350x8 --gres=gpu:1 --container-name=rocm-pt --container-writable \
  --container-mounts=/shared:/shared --container-image=docker://rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0 \
  --wrap="sleep infinity"
kubectl -n rx-pyxis exec -it rx-pyxis-slurm-worker-mi350x8-0 -c slurmd -- bash
nsenter -t <PID> -a -- bash      # PID = root 属主的 sleep 进程
scancel <jobid>
```

<a id="poc7-4"></a>

### 7.4 单节点 8-GPU AllReduce（busbw 367 GiB/s）

``` bash
sbatch -p mi350x8 -N1 --gres=gpu:8 --cpus-per-task=8 --mem=0 \
  --container-name=rocm-pt --container-writable --container-mounts=/shared:/shared \
  --container-image=docker://rocm/pytorch:rocm10.2.0_ubuntu24.04_py3.12_pytorch_release_2.15.0 \
  --job-name=ar742 --output=/shared/pyxis-test/ar742-%j.out \
  --wrap="export MASTER_ADDR=127.0.0.1 MASTER_PORT=29518; python3 /shared/pyxis-test/7_4_ar_16g.py"
```

**结果（COMPLETED 12 秒）：** busbw **367.00 GiB/s**，sample = 36×8⁵ 精确吻合。

**结论**：容器不是性能边界——enroot 只换 rootfs，设备/互联视图全部继承。

<a id="poc7-5"></a>

### 7.5 per-job GPU 隔离（env 软隔离）

**问题**：`--gres=gpu:4` 的作业，第 5-8 张卡碰得到吗？

**结果：** torch `device_count` = **4**（= 申请数）；机制：Slurm 设 `CUDA_VISIBLE_DEVICES=0,1,2,3` + `ROCR_VISIBLE_DEVICES=0,1,2,3`。

**结论：默认隔离 = env 过滤的软隔离。** 守规矩的运行时只见分到的卡 ✓；但 cgroup.conf 无 `ConstrainDevices=yes`——**进程清掉 env 仍可摸到全部卡**。生产：多用户必配 `ConstrainDevices=yes`。

<a id="poc7-6"></a>

### 7.6 `ENROOT_RESTRICT_DEV` 两值对照（y 值不可用）

**结果：** `y` 容器启动失败——enroot 设备钩子要 bind `/dev/log`，slurmd pod 里没有。`n` 一切正常。

**结论：** 传导路径成立（`--export` → Slurm env → enroot）；**y 值在 Slinky pod 语境开箱不可用**。生产：硬隔离只剩 `ConstrainDevices=yes`。

[↑ 回到目录](#top)

---

<a id="poc8"></a>

## 8. 跨节点 16-GPU AllReduce：GPU Direct RDMA（busbw 337.40 GiB/s）

mi325x8 两节点 × 8 GPU = 16 rank，每 rank 16 GiB——**POC 的终极测试**。

**发射配方（sbatch 脚本文件，动态决定 master，支持任意节点数）：**

脚本 `rx-pyxis/test/8_ar2n.sbatch`（提交前上 `/shared`）：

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

提交：`sbatch /shared/pyxis-test/8_ar2n.sbatch`（改 `--nodes=N` 即可跑 N 节点）

**`8_launch.sh`**（`rx-pyxis/test/`，容器内接收 sbatch 传来的 env）：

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

**NCCL 环境变量逐条**（launch 脚本开头的 6 行 export，跨节点正确组网的关键）：

| 变量 | 为什么 |
|------|--------|
| `NCCL_DEBUG=INFO` | 打开传输路径日志——本章"传输路径定案"的证据来源 |
| `NCCL_CROSS_NIC=0` | rail 锁定：收发固定同一块 NIC，贴合 `GPU_i ↔ fabric_i` 拓扑（3.2） |
| `NCCL_NET_DISABLE_INTRA=1` | 节点内流量禁走网卡——8 卡在 XGMI 域内直连 |
| `NCCL_IB_TC=104` | DO fabric 网络的 QoS 流量类别 |
| `NCCL_SOCKET_IFNAME=eth0` | bootstrap socket **只使用** eth0（注意是 `=` 赋值，写成 `==` 会变成**排除** eth0）；eth0 是 pod 唯一可路由口 |
| `NCCL_IB_HCA=mlx5_0..7` | verbs 数据面白名单——只走 fabric 口 |

**rank 为什么不用 `SLURM_NODEID`**：实测 NODEID 跟随**调度器分配顺序**，与主机名排序可反序（本实验两组作业正好各遇到一次）——直接拿它当 rendezvous 的 rank 会让 torchrun 组网挂起。故 launch 脚本按 NODE_LIST 中的**主机名位置**推 rank，master 同理取排序首节点——每个节点独立推导、全集群答案一致，与调度顺序无关。

**结果（job 23，COMPLETED 11 秒）：** busbw **337.40 GiB/s**，sample = 136×16⁵ 精确吻合。

**两个脚本均零硬编码节点数**——`--nodes=N` 改数字即可扩展，launch 脚本自动按 NODE_LIST 位置推 rank。复测（job 24/25）：调度器把 mi325x8-1 排为 NODELIST 首位（与首跑的排序正好相反），动态选 master 正确适配，busbw **336.96 / 336.27 GiB/s**（与 job 23 一致）。

**传输路径（NCCL 日志定案）：**

| 流量 | 传输 |
|------|------|
| **跨节点** | **`NET/IB/0/GDRDMA`**——fabric RoCE verbs + **GPU Direct RDMA**（472 行证据） |
| 节点内 | **XGMI**（Infinity Fabric 域内）——NCCL 日志标为 `P2P/IPC` |

[↑ 回到目录](#top)

---

<a id="poc9"></a>

## 9. 结论

<a id="poc9-1"></a>

### 9.1 总结论

**POC 目标达成**：客户需求"slurmd worker pod 运行任务时能拉起容器"——在 AMD GPU + DOKS（K8S 1.37）+ Slinky 上，用 **pyxis + enroot** 完整实现，且**性能不打折**：

| 层面 | 结论 |
|------|------|
| **可行性** | `srun/sbatch --container-image` → enroot → 容器内 GPU/RDMA/NIC/NFS 全访问 |
| **性能** | 单节点 367 GiB/s、跨两节点 337 GiB/s（**GPU Direct RDMA**）——容器不是性能边界 |
| **隔离** | env 软隔离（单管理员够用；多用户必配 `ConstrainDevices`） |
| **可运维** | sbatch 三层发射配方、`--container-save` 跨节点复用 |

<a id="poc9-2"></a>

### 9.2 核心数字

| 项 | 值 |
|----|-----|
| **mi350x8 单节点 8-GPU AllReduce** | **busbw 367.00 GiB/s** |
| **mi325x8 两节点 16-GPU AllReduce** | **busbw 337.40 GiB/s，GDRDMA** |
| 首个容器作业 | 4m29s（import 20GB）；named 复用秒级 |
| 正确性 | 全部精确吻合 |

<a id="poc9-3"></a>

### 9.3 新发现

| # | 发现 | 章节 |
|---|------|------|
| 1 | DOKS 1.37 GPU device plugin 不默认启用 | 1.3 |
| 2 | MI350X/MI325X NIC 供应商不同；64 renderD = 每 GPU 1 主 + 7 xcp | 1.4/3.2 |
| 3 | rail 映射两型一致 | 3.2/7.3 |
| 4 | libionic 装配层级 = 训练容器层 | 4.3/7.2 |
| 5 | 启动竞态 + rdma capacity 归零 | 6.2.3 |
| 6 | 容器 rootfs 默认只读；name+writable 留存 | 7.2 |
| 7 | GPU 隔离 = env 软隔离 | 7.5 |
| 8 | `ENROOT_RESTRICT_DEV=y` pod 语境不可用 | 7.6 |
| 9 | **`SLURM_NODEID` 与主机名可反序** | 8 |
| 10 | pyxis 三层发射形态 | 8 |

<a id="poc9-4"></a>

### 9.4 生产部署清单

1. **多用户**：`ConstrainDevices=yes` + SSSD/LDAP + 非 root 用户
2. **训练镜像固化**：rocm/pytorch + libionic + 工具 → Dockerfile
3. **安全收紧**：SSH 限源、NFS exports 收紧、NetworkPolicy
4. **规模化**：镜像预热、节点盘可写层空间、KEDA（未验证）
5. **运维**：升级演练、监控告警

<a id="poc9-5"></a>

### 9.5 未测与后续

多用户身份（SSSD）、自动伸缩、MI350X 跨节点（单节点无法测）、slurm-bridge 对照、升级演练。

<a id="poc9-6"></a>

### 9.6 环境处置

`rs-slinky-poc` 集群按需保留或销毁（重建凭本软件包完整复现）。产物：本目录 = 概念文档（concepts）+ 实验记录（本文）+ 全部部署与测试工件。

[↑ 回到目录](#top)

---

## 参考文献

| 来源 | 链接 | 内容 |
|------|------|------|
| DO 官方：多节点 GPU 集群配置 | https://docs.digitalocean.com/products/kubernetes/how-to/configure-multinode-gpus/ | fabric GPU 节点的 DOKS 侧配置指南（NAD/Multus/RDMA），本 POC 第 3 章的基础 |
| Pyxis（NVIDIA） | https://github.com/NVIDIA/pyxis | SPANK 插件源码与参数文档 |
| Enroot（NVIDIA） | https://github.com/NVIDIA/enroot | daemonless 运行时源码与设计文档 |
| AMD Enroot/Pyxis 指南 | https://instinct.docs.amd.com/projects/container-toolkit/en/latest/container-runtime/enroot-pyxis-installation.html | gres 配方、设备级隔离 |
| Slinky 上游 | https://github.com/SlinkyProject/slurm-operator | operator 源码、chart、兼容矩阵 |
| Issue #238 | https://github.com/SlinkyProject/slurm-operator/issues/238 | slurmd privileged 不可配置的跟踪 |

---

<a id="appendix"></a>

## 附录：集群资源全貌（`kubectl get all -A`）

2026-12-27 实测，集群运行态快照（POC 完成后的全量资源；排障与重建后 diff 对照用）。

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

[↑ 回到目录](#top)
