<a id="top"></a>

# 部署Slinky集群

> 在 DigitalOcean Kubernetes（DOKS）上部署 Slinky（Slurm on Kubernetes，模式 A）的实操记录。章节按实施顺序：集群 → 共享存储（NFS）→ 记账数据库（MariaDB）→ Slinky。**已部署内容的汇总见"部署总览"。**
>
> 本文档只写实操（步骤、命令、实测结果）。概念和原理见 `basic-concepts.md`，集成方式和选型见 `slurm-k8s.md`。YAML 在子目录 `basic/`，备份在 `backup/`。命令都在 nuc 上、本文档所在目录执行。文中"推断""未实测""未验证"的内容，是没有在本集群验证过的。

## 目录

- **[部署总览](#overview)**
- **[1. 创建K8S集群](#c1)**
  - [1.1 集群规划](#c1-1)
  - [1.2 前置条件](#c1-2)
  - [1.3 创建集群](#c1-3)
  - [1.4 验证集群](#c1-4)
  - [1.5 GPU 节点检查](#c1-5)
  - [1.6 集群自带组件](#c1-6)
  - [1.7 清理](#c1-7)
- **[2. 部署NFS共享存储](#c2)**
  - [2.1 方案](#c2-1)
  - [2.2 YAML 文件和两个要点](#c2-2)
  - [2.3 部署](#c2-3)
  - [2.4 验证](#c2-4)
  - [2.5 注意事项](#c2-5)
  - [2.6 清理（需要时）](#c2-6)
- **[3. 部署MariaDB（Slurm 记账数据库）](#c3)**
  - [3.1 方案](#c3-1)
  - [3.2 YAML 文件和要点](#c3-2)
  - [3.3 部署](#c3-3)
  - [3.4 验证](#c3-4)
  - [3.5 创建的全部资源及查看方法](#c3-5)
  - [3.6 手工访问数据库](#c3-6)
  - [3.7 注意事项](#c3-7)
  - [3.8 清理（需要时）](#c3-8)
- **[4. 部署Slinky（模式 A：Slurm 运行在 K8S 里）](#c4)**
  - [4.1 前置条件](#c4-1)
  - [4.2 目标架构](#c4-2)
  - [4.3 版本与镜像](#c4-3)
  - [4.4 部署步骤](#c4-4)
  - [4.5 values 说明](#c4-5)
  - [4.6 验证](#c4-6)
  - [4.7 使用、扩缩容和升级](#c4-7)
  - [4.8 暂不做的内容与风险](#c4-8)
  - [4.9 回滚](#c4-9)
  - [4.10 GPU 故障检测与处理（现状与方案）](#c4-10)
  - [4.11 扩容实验：增加一个 H100 节点](#c4-11)
- **[附录：各命名空间的资源清单](#appendix-resources)**
- **[附录：参考链接](#appendix)**

---

<a id="overview"></a>

## 部署总览

截至 2026-11-19，集群 `rs-nyc2-hybrid-solutions` 上已部署并验证的内容。细节见对应章节，这里只做汇总。

**版本：** Kubernetes（DOKS）1.36.6；Slurm 26.05.6；slurm-operator 和 slurm chart 1.2.4；cert-manager v1.21.3；mariadb-operator 26.10.2；MariaDB 11.8.9。

**Helm release**（`helm list -A`，共 5 个，全部 `deployed`、REVISION 1）：

| release | 命名空间 | chart | 内容 | 章节 |
|---------|----------|-------|------|------|
| `mariadb-operator-crds` | `default` | 26.10.2 | MariaDB 的 12 个 CRD（命名空间只是 Helm 记录的存放位置，CRD 是集群级的） | 3 |
| `mariadb-operator` | `mariadb` | 26.10.2 | operator、cert-controller、webhook 共 3 个 pod | 3 |
| `cert-manager` | `cert-manager` | v1.21.3 | 3 个 pod，6 个 CRD | 4 |
| `slurm-operator` | `slinky` | 1.2.4 | operator 和 webhook 共 2 个 pod，6 个 CRD | 4 |
| `slurm` | `slurm` | 1.2.4 | Controller、RestApi、Accounting、LoginSet、2 个 NodeSet；values 为 `basic/slurm-values.yaml` | 4 |

**不属于 Helm release 的资源**（`kubectl apply`）：命名空间 `slurm`、`slinky`（`cert-manager`、`mariadb` 由 `helm --create-namespace` 创建）；PV `do-nfs-pv` 和 PVC `do-nfs-pvc`（`basic/nfs-pv.yaml`、`nfs-pvc.yaml`，第 2 章）；`MariaDB` `mariadb` 及 operator 据此生成的 StatefulSet、Service、Secret、`Database`/`User`/`Grant` 等（`basic/mariadb.yaml`，第 3 章）。

**各命名空间的 pod：**

| 命名空间 | pod 数 | 内容 |
|----------|--------|------|
| `slurm` | 7 | `slurm-controller-0`、`slurm-accounting-0`（slurmdbd）、`slurm-restapi-*`、`slurm-login-slinky-*`、`slurm-worker-h100-0`、`slurm-worker-mi325-0`、`mariadb-0` |
| `slinky` | 2 | `slurm-operator`、`slurm-operator-webhook` |
| `mariadb` | 3 | `mariadb-operator`、`-cert-controller`、`-webhook` |
| `cert-manager` | 3 | `cert-manager`、`-cainjector`、`-webhook` |
| `kube-system` | 33 | DOKS 自带组件，加你另行安装的 `ssh-pubkey-installer` |

**存储（3 个 PV）：**

| PV | 容量 | 类型 | 回收策略 | 绑定到 | 用途 |
|----|------|------|----------|--------|------|
| `do-nfs-pv` | 100Gi | NFS，RWX（`10.100.0.12`，集群之外） | Retain | `slurm/do-nfs-pvc` | `/shared`，登录节点和计算节点共享 |
| `pvc-bcbc1c75-...` | 10Gi | 块存储，RWO，`do-block-storage-retain` | Retain | `slurm/storage-mariadb-0` | MariaDB 数据目录 |
| `pvc-e3a73b41-...` | 4Gi | 块存储，RWO，`do-block-storage` | **Delete** | `slurm/statesave-slurm-controller-0` | slurmctld 状态目录 |

**Slurm 集群：** 节点 `h100-0`（NVIDIA H100）、`mi325-0`（AMD MI325X），各 1 个 slurmd pod；分区 `h100`、`mi325`、`all`（默认）；记账用 slurmdbd + MariaDB，集群名 `slurm_slurm`，库里 34 张表；入口 `kubectl -n slurm exec -it <login pod 名> -- bash`（登录节点 Service 是 `ClusterIP`，集群外不能直接访问）；用户只有 root（多用户身份和 SSH 未配置）。

**常用检查命令：**

``` bash
helm list -A                                                         # 5 个 release
kubectl -n slurm get pods; kubectl -n slurm get nodesets             # Slurm 集群、数据库、副本数
kubectl -n slurm exec slurm-controller-0 -c slurmctld -- sinfo -N    # Slurm 节点状态
kubectl get pv                                                       # 3 个 PV
```

[↑ 回到目录](#top)

---

<a id="c1"></a>

## 1. 创建K8S集群

**目标：** 用 DigitalOcean Kubernetes（DOKS）创建 Slinky 的底座：CPU 节点池承载管理组件（slurmctld、slurmdbd、operator 等），NVIDIA H100 和 AMD MI325X 两个 GPU 节点池作为 Slurm 计算节点。

<a id="c1-1"></a>

### 1.1 集群规划

| 项目 | 取值 |
|------|------|
| 集群名称 / ID | `rs-nyc2-hybrid-solutions` / `b3af095b-4f2d-4e23-8ebe-28abed89e69a` |
| 区域 / VPC | `nyc2` / `default-nyc2`（`10.100.0.0/20`） |
| K8S 版本 | `1.36.6-do.0` |
| CPU 节点池 | `rs-cpu-pool`：3 × `s-4vcpu-16gb-320gb-intel`（创建时 2 个，2026-11-19 04:11 UTC 手工扩到 3 个） |
| NVIDIA 节点池 | `rs-h100-pool`：1 × `gpu-h100x1-80gb`（1 张 H100 80GB） |
| AMD 节点池 | `rs-mi325-pool`：1 × `gpu-mi325x1-256gb`（1 张 MI325X 256GB） |
| 标签 | `rs-test` |

> 2026-11-19 曾临时在 `rs-h100-pool` 增加 1 个 H100 节点做扩容实验（见 4.11），实验后已删除，节点池恢复为 1 个节点。

<a id="c1-2"></a>

### 1.2 前置条件

- 已安装 `doctl`（本环境 2.5.0）并完成认证（`doctl auth init`），已安装 `kubectl` 和 Helm。
- 账号在 `nyc2` 有 GPU Droplet 配额（`gpu-h100x1-80gb`、`gpu-mi325x1-256gb`）。
- 本文档的命令都在 nuc 上执行，且在本文档所在目录运行。

<a id="c1-3"></a>

### 1.3 创建集群

集群由用户创建，原始命令没有记录，下面是**根据实际参数还原的等效命令**：

``` bash
doctl kubernetes cluster create rs-nyc2-hybrid-solutions \
  --region nyc2 \
  --version 1.36.6-do.0 \
  --node-pool "name=rs-cpu-pool;size=s-4vcpu-16gb-320gb-intel;count=2" \
  --node-pool "name=rs-h100-pool;size=gpu-h100x1-80gb;count=1" \
  --node-pool "name=rs-mi325-pool;size=gpu-mi325x1-256gb;count=1" \
  --tag "rs-test"
```

**创建后必须手动下载 kubeconfig**（本环境中创建命令不会自动配置 kubectl）：

``` bash
doctl kubernetes cluster kubeconfig save rs-nyc2-hybrid-solutions
```

它把访问配置合并到 `~/.kube/config` 并切换当前上下文到 `do-nyc2-rs-nyc2-hybrid-solutions`；不执行的话，`kubectl` 仍指向之前的集群。创建命令默认等待集群就绪，加 `--wait=false` 则异步返回，之后再执行上面这条。

<a id="c1-4"></a>

### 1.4 验证集群

``` bash
doctl kubernetes cluster list
kubectl config current-context        # do-nyc2-rs-nyc2-hybrid-solutions
kubectl get nodes -L doks.digitalocean.com/node-pool,node.kubernetes.io/instance-type
```

实际结果（集群创建于 2026-11-19 00:27 UTC，状态 `running`）：

```
NAME                   STATUS   VERSION   NODE-POOL       INSTANCE-TYPE
rs-cpu-pool-3a0dw0     Ready    v1.36.6   rs-cpu-pool     s-4vcpu-16gb-320gb-intel
rs-cpu-pool-3a0dwd     Ready    v1.36.6   rs-cpu-pool     s-4vcpu-16gb-320gb-intel
rs-cpu-pool-3a1rrc     Ready    v1.36.6   rs-cpu-pool     s-4vcpu-16gb-320gb-intel   （手工加的第 3 个）
rs-h100-pool-3a0dw1    Ready    v1.36.6   rs-h100-pool    gpu-h100x1-80gb
rs-mi325-pool-3a0dwz   Ready    v1.36.6   rs-mi325-pool   gpu-mi325x1-256gb
```

节点系统：Debian 13（trixie），内核 6.12.113，containerd 2.3.6，节点内网地址在 `10.100.0.x`。节点可分配资源：

| 节点池 | CPU | 内存 |
|--------|-----|------|
| rs-cpu-pool | 3.89 核 | 约 13.3GiB |
| rs-h100-pool | 19.85 核 | 约 224.7GiB |
| rs-mi325-pool | 19.85 核 | 约 147.5GiB |

<a id="c1-5"></a>

### 1.5 GPU 节点检查

后续的 NodeSet 需要按下表设置 `nodeSelector` 和 `tolerations`：

| 节点池 | 标签 | 污点 |
|--------|------|------|
| rs-h100-pool | `doks.digitalocean.com/gpu-brand=nvidia`、`gpu-model=h100`、`image-variant=gpu-nvidia`、`nvidia.com/gpu=1` | `nvidia.com/gpu:NoSchedule` |
| rs-mi325-pool | `doks.digitalocean.com/gpu-brand=amd`、`gpu-model=mi325x`、`image-variant=gpu-amd`、`amd.com/gpu=1` | `amd.com/gpu:NoSchedule` |

集群自带 NVIDIA 和 AMD 两个 device plugin，把 GPU 作为资源暴露给 K8S：

``` bash
kubectl get nodes -o custom-columns='NAME:.metadata.name,NVIDIA:.status.allocatable.nvidia\.com/gpu,AMD:.status.allocatable.amd\.com/gpu'
kubectl -n kube-system get pods | grep -E "device-plugin|dcgm|amd"
```

实际结果：H100 节点 `NVIDIA=1`，MI325X 节点 `AMD=1`，CPU 节点都是 `<none>`。

> 节点刚创建时 `allocatable` 里**没有** GPU 资源，device plugin 注册后（约一两分钟）才出现；部署带 GPU 请求的 pod 之前要先确认。容器里能不能看到驱动工具是另一回事，见 4.3。

<a id="c1-6"></a>

### 1.6 集群自带组件

`kube-system` 里的组件：

| 组件 | 作用 |
|------|------|
| cilium（4）、hubble-relay、hubble-ui | CNI 与网络可观测 |
| coredns（2）、konnectivity-agent（2） | DNS、控制面到节点的隧道 |
| csi-do-node（4） | DO 块存储 CSI |
| k8s-nvidia-device-plugin、amd-gpu-device-plugin | 各 1 个，分别运行在 H100 和 MI325X 节点 |
| do-node-agent、DCGM exporter、AMD 指标 exporter、doks-telemetry-config-reloader | 监控与遥测 |
| ssh-pubkey-installer | 每个节点 1 个，**用户另行安装**，用于 SSH 访问节点（不是 DOKS 自带，也不是本文档的步骤创建的） |

存储类：`do-block-storage`（缺省，RWO）、`-retain`、`-xfs`、`-xfs-retain`，**没有 RWX 存储类**，所以共享的 `/shared` 用 NFS（第 2 章）。集群创建时是干净的（只有 `default`、`kube-*` 命名空间，没有 PV/PVC），之后按第 2 到 4 章依次部署。

<a id="c1-7"></a>

### 1.7 清理

``` bash
doctl kubernetes cluster delete rs-nyc2-hybrid-solutions     # 删除集群及全部节点，不可恢复
```

[↑ 回到目录](#top)

---

<a id="c2"></a>

## 2. 部署NFS共享存储

**目标：** 给登录节点和计算节点一个共享的 `/shared`（脚本、数据、作业输出）。它要求 RWX，集群自带的块存储只支持 RWO，所以接入 VPC 内已有的 NFS 服务，用静态 PV/PVC。

<a id="c2-1"></a>

### 2.1 方案

| 项目 | 取值 |
|------|------|
| NFS 服务 | `10.100.0.12`（VPC 内网），导出路径 `/35310957/d0effffa-7098-4ee2-a498-80810845ea0a`，`df` 显示容量 500G |
| PV | `do-nfs-pv`：100Gi（仅作调度提示，NFS 不强制配额）、`ReadWriteMany`、回收策略 `Retain` |
| PVC | `do-nfs-pvc`：命名空间 `slurm`，请求 10Gi，用 `volumeName` 直接绑定 `do-nfs-pv` |
| 挂载选项 | `vers=4.1`、`nconnect=8`、`hard`、`timeo=600`、`retrans=2` |

NFS 服务在本文档之外创建，**独立于 K8S 集群**：集群删除或重建后，导出目录和数据仍在，只需重新创建命名空间、PV、PVC。

<a id="c2-2"></a>

### 2.2 YAML 文件和两个要点

文件在 `basic/`：`nfs-pv.yaml`（PV）、`nfs-pvc.yaml`（PVC）、`nfs-test.yaml`（验证用的三个临时 pod，见 2.4）。

- **命名空间：** PV 是集群级资源，不写命名空间；PVC 是命名空间资源，必须与使用它的 pod 同命名空间。`nfs-pvc.yaml` 里没有写 `namespace`，部署时用 `-n slurm` 指定，YAML 不改。
- **`storageClassName: ""`：** 表示"不属于任何 StorageClass"，**不是**缺省类（缺省类是 `do-block-storage`）。PV 和 PVC 都要显式写 `""`：PVC 如果省略这个字段，K8S 会套用缺省类去动态创建块存储卷，而不是绑定这块 NFS。概念见 [basic-concepts.md 第 3 条](basic-concepts.md#storageclass)。

<a id="c2-3"></a>

### 2.3 部署

``` bash
kubectl create namespace slurm
kubectl apply -f basic/nfs-pv.yaml
kubectl apply -n slurm -f basic/nfs-pvc.yaml
kubectl get pv do-nfs-pv; kubectl get pvc -n slurm do-nfs-pvc
```

实际结果：PV 和 PVC 都是 `Bound`，100Gi，`RWX`，PV 回收策略 `Retain`。`Bound` 只说明对象匹配，是否真能挂载要看 2.4。

<a id="c2-4"></a>

### 2.4 验证

在 CPU、NVIDIA、AMD 三类节点上各起一个临时 pod 挂载 `do-nfs-pvc`，互相读写（GPU 节点需容忍各自的污点）：

``` bash
kubectl apply -f basic/nfs-test.yaml
kubectl -n slurm wait --for=condition=Ready pod/nfs-test-cpu pod/nfs-test-gpu pod/nfs-test-amd --timeout=180s
kubectl -n slurm exec nfs-test-cpu -- sh -c 'ls -l /shared; cat /shared/test-gpu.txt /shared/test-amd.txt; mount | grep " /shared "; df -h /shared'
kubectl -n slurm exec nfs-test-gpu -- cat /shared/test-amd.txt /shared/test-cpu.txt
kubectl -n slurm exec nfs-test-amd -- cat /shared/test-gpu.txt /shared/test-cpu.txt
# 清理
kubectl -n slurm exec nfs-test-cpu -- rm -f /shared/test-cpu.txt /shared/test-gpu.txt /shared/test-amd.txt
kubectl delete -f basic/nfs-test.yaml
```

实际结果（2026-11-19）：

- 三个 pod 都在 2 秒内 Running：CPU 节点、`rs-h100-pool-3a0dw1`、`rs-mi325-pool-3a0dwz` 都能挂载。
- 三个节点互相读到了对方写的文件。
- 挂载参数生效：`nfs4`、`vers=4.1`、`nconnect=8`、`hard`、`timeo=600`、`retrans=2`、`rsize/wsize=1048576`；`df` 显示 500G，已用 0。
- 共享里已有 `rshue` 目录（uid/gid 1001，创建于 11-15，不是本文档创建的），说明数据独立于 K8S 集群。

<a id="c2-5"></a>

### 2.5 注意事项

- **共享里已有数据：** 使用时避免覆盖 `rshue`。
- **属主映射：** root 写入的文件属主显示为 `nobody`，疑为服务端的 root squash（配置未验证）。Slurm 用户的 uid 要与共享目录的属主规划一致，否则会有权限问题。
- **NFS 是单点：** 服务不可用时，因为 `hard` 选项，挂载它的 pod 的 I/O 会持续重试而挂起。
- **GPU 节点网络调优：** DigitalOcean 的 NFS 文档里有"Optimize NFS Performance on GPU Nodes"一节，用 DaemonSet 把 GPU 节点的 MTU 调到 9000（我没有读原文）。本集群是否需要没有评估，也没有启用。

<a id="c2-6"></a>

### 2.6 清理（需要时）

``` bash
kubectl delete pvc -n slurm do-nfs-pvc
kubectl delete pv do-nfs-pv          # 回收策略是 Retain，只删 K8S 对象，NFS 上的数据不受影响
```

[↑ 回到目录](#top)

---

<a id="c3"></a>

## 3. 部署MariaDB（Slurm 记账数据库）

**目标：** Slurm 的记账功能（`sacct`、`sreport`、fairshare、QoS）由 slurmdbd 提供，它需要一个 MySQL/MariaDB 数据库。slurm chart **不会自动部署数据库**，所以先在集群里用 mariadb-operator 部署一个 MariaDB，作为第 4 章的记账后端。数据放在 `do-block-storage-retain` 的块存储卷上，不用 NFS（原因见 [basic-concepts.md 第 2 条](basic-concepts.md#db-storage)）。

<a id="c3-1"></a>

### 3.1 方案

| 项目 | 取值 |
|------|------|
| 管理方式 | mariadb-operator：chart `mariadb-operator-crds` 和 `mariadb-operator`，版本 26.10.2，命名空间 `mariadb` |
| 数据库实例 | `MariaDB` 资源 `mariadb`，命名空间 `slurm`，单实例（pod `mariadb-0`），镜像 `docker.io/library/mariadb:11.8`（实测 11.8.9） |
| 存储 | 10Gi，RWO，`do-block-storage-retain`（回收策略 Retain） |
| 访问 | Service `mariadb`（ClusterIP，3306），库 `slurm_acct_db`，用户 `slurm` |
| 密码 | operator 自动生成：Secret `mariadb-password`（`slurm` 用户）、`mariadb-root`（root） |
| 对接 Slurm | 名称、库名、用户、Secret 名都与 slurm chart 的 `accounting.storageConfig` 缺省值一致，第 4 章不用改 |

<a id="c3-2"></a>

### 3.2 YAML 文件和要点

文件在 `basic/`：`mariadb.yaml`（`MariaDB` 资源，每个字段都有注释）、`mariadb-test.yaml`（验证用的临时客户端 pod，见 3.4）、`mariadb-tls-test.yaml`（验证 TLS 与密码认证，结果见 [basic-concepts.md 第 5 条](basic-concepts.md#mariadb-tls)）。

| 配置 | 说明 |
|------|------|
| `image: docker.io/library/mariadb:11.8` | 此版本的 CRD 要求显式写镜像（上游文档示例没写），且只支持 MariaDB 官方镜像；`11.8` 是浮动 tag |
| `generate: true`（root 和 `slurm` 密码） | operator 自动生成密码并写入 Secret，不需要手动创建 |
| `storage.storageClassName: do-block-storage-retain` | 缺省的 `do-block-storage` 回收策略是 `Delete`，删 PVC 时卷和数据一起删；`-retain` 保留卷，更适合数据库，代价是清理时要手动删卷（3.8） |
| `resources` | requests 250m CPU / 512Mi，limits 1Gi 内存，避免占用过多管理节点内存 |
| `innodb_buffer_pool_size=256M`、`innodb_log_file_size=64M` | 上游示例是 4096M 和 1024M，对每台约 13.3GiB 的管理节点偏重，记账数据量很小，所以调小 |
| `myCnf` 块的内容 | 它是多行字符串，块内每个字符（包括 `#` 注释）都会原样写进 `my.cnf`；改块内任何内容都会改变线上配置，operator 可能因此重启数据库，所以参数说明写在块外的注释里 |

<a id="c3-3"></a>

### 3.3 部署

``` bash
helm repo add mariadb-operator https://helm.mariadb.com/mariadb-operator
helm repo update mariadb-operator
helm install mariadb-operator-crds mariadb-operator/mariadb-operator-crds --version 26.10.2
helm install mariadb-operator mariadb-operator/mariadb-operator --version 26.10.2 \
  --namespace mariadb --create-namespace
kubectl -n mariadb rollout status deploy --timeout=180s

kubectl apply -f basic/mariadb.yaml
kubectl -n slurm wait --for=condition=Ready pod/mariadb-0 --timeout=240s
```

operator 有三个 pod（`mariadb-operator`、`-cert-controller`、`-webhook`）。它自带 cert-controller 管理自己的证书，**不依赖第 4 章的 cert-manager**。

<a id="c3-4"></a>

### 3.4 验证

``` bash
kubectl -n mariadb get pods
kubectl -n slurm get mariadb,pods,svc,pvc
kubectl get pv | grep mariadb

kubectl apply -f basic/mariadb-test.yaml          # 临时客户端：登录、看库、建表/插入/查询/删表、查参数
kubectl -n slurm logs mariadb-client-test         # pod 变为 Completed 后查看
kubectl delete -f basic/mariadb-test.yaml
```

实际结果（2026-11-19）：

- operator 三个 pod 在 CPU 节点上 Running；`MariaDB` 资源 `READY=True`、`PRIMARY=mariadb-0`；Service `mariadb`（3306）和 `mariadb-internal`（headless）。
- PVC `storage-mariadb-0`：10Gi，RWO，`do-block-storage-retain`，对应 PV 回收策略 `Retain`。
- 客户端 pod 经 Service 以 `slurm` 用户登录成功，看到库 `slurm_acct_db`，建表、插入、查询、删表均成功。
- `myCnf` 已生效：`innodb_buffer_pool_size=268435456`（256M）、`innodb_log_file_size=67108864`（64M）、`max_allowed_packet=268435456`；版本 `11.8.9-MariaDB-ubu2404`。

**PVC `storage-mariadb-0` 是怎么来的：** 没有哪个 YAML 或命令直接创建它。`mariadb.yaml` 里只写了 `spec.storage`；operator 据此创建 StatefulSet `mariadb`，并把存储配置写进它的 `volumeClaimTemplates`（模板名 `storage`，与 YAML 一致，已核对）；StatefulSet 按 `<模板名>-<pod 名>` 创建 PVC；CSI 驱动再按存储类创建 PV 和块存储卷。它带标签 `pvc.k8s.mariadb.com/role: storage`，**没有 ownerReference**（已核对）。概念见 [basic-concepts.md 第 3 条](basic-concepts.md#storageclass)。

<a id="c3-5"></a>

### 3.5 创建的全部资源及查看方法

本章只手写了 1 个 `MariaDB` 资源，实际创建了几十个对象（2026-11-19 用 `kubectl` 盘点）。

**① 手写的：** `MariaDB` `slurm/mariadb`（`kubectl -n slurm describe mariadb mariadb` 看状态和事件）。

**② operator 为它创建的（命名空间 `slurm`）：**

| 类别 | 资源 | 作用 |
|------|------|------|
| 工作负载 | StatefulSet `mariadb`、ControllerRevision、Pod `mariadb-0` | 数据库本体；pod 只有一个容器 `mariadb`，没有 init 容器和 sidecar；存储卷：`storage`（PVC，挂 `/var/lib/mysql`）、`config`（三个 ConfigMap，挂 `/etc/mysql/conf.d`）、`pki`（证书，挂 `/etc/pki`） |
| 存储 | PVC `storage-mariadb-0` | 见上 |
| 网络 | Service `mariadb`（ClusterIP，3306）、`mariadb-internal`（headless） | 前者是客户端（slurmdbd）的入口，后者给 StatefulSet 的 pod 稳定的 DNS 名 |
| 配置 | ConfigMap `mariadb-config`、`-default`、`-tls` | 分别是我们的 `myCnf`；operator 的默认参数（`skip-name-resolve` 等）；TLS 参数（`tls_version = TLSv1.3`、`require_secure_transport = false`，即**启用 TLS 但不强制**） |
| 密码 | Secret `mariadb-root`、`mariadb-password`、`internal-mariadb` | root 密码；`slurm` 用户密码（第 4 章 slurmdbd 引用）；后者是 operator 内部使用的密码（推测，用途未核实） |
| 证书 | Secret `mariadb-ca`（CA 证书和私钥）、`mariadb-ca-bundle`（只含 CA 证书）、`mariadb-server-cert`、`mariadb-client-cert` | TLS 证书（有效期等见 [basic-concepts.md 第 5 条](basic-concepts.md#mariadb-tls)） |
| 身份 | ServiceAccount `mariadb` | pod 使用 |
| 子资源（也是 CR） | `Database` `mariadb-database`；`User` `mariadb-user` + `Grant` `mariadb-user-all`；`User` `mariadb-mariadb-sys` + `Grant` `mariadb-mariadb-sys-global-priv` | operator 把 `database`、`username` 展开成独立资源：库 `slurm_acct_db`（utf8）；用户 `slurm` 及其对 `slurm_acct_db.*` 的权限；内置账号 `mariadb.sys` 及其权限（用途未核实） |

另外，`CiliumEndpoint` 是 CNI 自动生成的，`kube-root-ca.crt` 和 `default` ServiceAccount 是每个命名空间自带的，都不是我们或 operator 创建的。

**③ operator 本体（命名空间 `mariadb`）：** 3 个 Deployment（`mariadb-operator`、`-cert-controller`、`-webhook`）及其 ReplicaSet 和 Pod；Service `mariadb-operator-webhook`；3 个 ServiceAccount；2 组 Role/RoleBinding；ConfigMap `mariadb-operator-env`；Secret `mariadb-operator-webhook-ca`、`-cert`（由 cert-controller 管理，**不使用 cert-manager**）；Helm 记录 Secret。

**④ 集群级（无命名空间）：** 12 个 CRD（`*.k8s.mariadb.com`：`MariaDB`、`Backup`、`Database`、`User`、`Grant`、`Connection`、`ExternalMariaDB`、`MaxScale`、`PhysicalBackup`、`PointInTimeRecovery`、`Restore`、`SqlJob`）；ValidatingWebhookConfiguration `mariadb-operator-webhook`（只有 validating）；4 个 ClusterRole 和 3 个 ClusterRoleBinding；PV `pvc-bcbc1c75-a738-41fd-b0e8-0ce6edc61344`；命名空间 `mariadb`；`default` 命名空间里 CRD 那个 Helm release 的记录 Secret。

**⑤ 集群之外：** PV 背后是 DO 上的一个 10GiB 块存储卷（区域 nyc2），**即使 PVC 和 PV 被删除也会保留**（Retain）。

**⑥ 临时资源：** `mariadb-client-test` pod 用完已删除。

查看命令（注意 `kubectl get all` **不显示** ConfigMap、Secret、PVC、ServiceAccount 和 CR，必须明确写出类型）：

``` bash
kubectl -n slurm get statefulset,controllerrevision,pod,svc,pvc,cm,sa,secret
kubectl -n slurm get mariadb,database,user,grant
kubectl -n slurm get cm mariadb-config -o yaml                       # 某个 ConfigMap 的内容
kubectl -n slurm describe secret mariadb-ca                          # 只看 Secret 的键和大小，不显示值
kubectl -n mariadb get deploy,svc,sa,role,rolebinding,cm,secret      # operator 本体
kubectl get crd | grep mariadb; kubectl api-resources --api-group=k8s.mariadb.com
kubectl get validatingwebhookconfigurations,clusterrole,clusterrolebinding | grep mariadb
helm list -A                                                         # mariadb-operator（mariadb）、mariadb-operator-crds（default）

# 块存储卷对应关系：PV 的卷 ID 与 DO 上的卷
kubectl get pv pvc-bcbc1c75-a738-41fd-b0e8-0ce6edc61344 -o jsonpath='{.spec.csi.volumeHandle}{"\n"}'
doctl compute volume list --format ID,Name,Size,Region | grep bcbc1c75     # 账号下有很多别的卷，务必用 PVC 编号过滤

# 卷挂在哪个节点（块存储挂在运行 pod 的节点上，不是挂在 pod 上）
kubectl -n slurm get pod mariadb-0 -o jsonpath='{.spec.nodeName}{"\n"}'
kubectl get volumeattachment | grep pvc-bcbc1c75
kubectl get nodes -o custom-columns=NAME:.metadata.name,PROVIDER:.spec.providerID      # 节点与 Droplet ID 的对应
doctl compute volume get a3db0b1e-e3bf-11f1-836f-5247a26562b8 --format Name,Size,Region,DropletIDs
```

实测：`mariadb-0` 在 `rs-cpu-pool-3a0dwd`，卷挂在 Droplet `620875204`，与该节点的 providerID 一致。pod 被重新调度到别的节点时，卷先卸下再挂到新节点（概念见 [basic-concepts.md 第 3 条](basic-concepts.md#storageclass)）。

<a id="c3-6"></a>

### 3.6 手工访问数据库

以下命令均在 2026-11-19 实测可用。

``` bash
# 1. 进 pod 用 root 登录（pod 里已有环境变量 MARIADB_ROOT_PASSWORD，不用查 Secret）
kubectl -n slurm exec -it mariadb-0 -c mariadb -- sh -c 'mariadb -u root -p"$MARIADB_ROOT_PASSWORD"'

# 2. 用 slurm 用户登录（slurmdbd 用的就是这个账号；密码从 Secret 读，用环境变量传入）
kubectl -n slurm exec -it mariadb-0 -c mariadb -- \
  env MYSQL_PWD="$(kubectl -n slurm get secret mariadb-password -o jsonpath='{.data.password}' | base64 -d)" \
  mariadb -u slurm slurm_acct_db

# 3. 不进交互界面，直接执行 SQL
kubectl -n slurm exec mariadb-0 -c mariadb -- sh -c \
  'mariadb -u root -p"$MARIADB_ROOT_PASSWORD" -e "SHOW DATABASES; SELECT VERSION();"'

# 4. 端口转发后用 nuc 上的 mysql 客户端（实测走 TLS）
kubectl -n slurm port-forward svc/mariadb 13306:3306 &
MYSQL_PWD="$(kubectl -n slurm get secret mariadb-password -o jsonpath='{.data.password}' | base64 -d)" \
  mysql -h 127.0.0.1 -P 13306 -u slurm slurm_acct_db
kill %1

# 5. 日志
kubectl -n slurm logs mariadb-0 -c mariadb --tail=50
```

实测的用户有 `root`、`slurm`、`mariadb.sys`、`healthcheck`；库有 `slurm_acct_db`、`mysql`、`information_schema`、`performance_schema`、`sys`。部署 slurmdbd 之前 `slurm_acct_db` 是空的，第 4 章部署后它自动建了 34 张表。

注意：记账库由 slurmdbd 管理，建议只读排查，不要手工改表；`SHOW GRANTS` 的输出里带有密码哈希，不要贴进文档或聊天；密码用 `MYSQL_PWD` 环境变量传入比 `-p密码` 好（不出现在命令行参数里），但仍会出现在本地进程的环境里；不要把明文密码写进文档或 YAML。

<a id="c3-7"></a>

### 3.7 注意事项

- **单实例，无高可用，无自动备份：** 数据库丢失会导致历史记账记录丢失。需要时再用 operator 的 `Backup` 资源或外部手段，本章没有配置。
- **TLS：** 服务端启用了 TLS 但不强制，密码认证是必须的；slurmdbd 不配置 TLS 即可连上（记账已验证），它是否使用 TLS 未验证。完整的实测对照、证书有效期（服务端证书约 90 天，到 2027-02-17）见 [basic-concepts.md 第 5 条](basic-concepts.md#mariadb-tls)。
- **管理节点内存：** 数据库 pod 限制 1Gi，加上 operator 的三个 pod，每台管理节点约 13.3GiB 可分配，足够。

<a id="c3-8"></a>

### 3.8 清理（需要时）

``` bash
kubectl delete -f basic/mariadb.yaml
helm uninstall mariadb-operator -n mariadb
helm uninstall mariadb-operator-crds
kubectl delete ns mariadb
```

- **卷不会随之删除：** PVC 没有 ownerReference，删除 `MariaDB` 资源或 StatefulSet 时 K8S 不会级联删除它（未实测删除）；存储类又是 Retain，所以 PVC 和块存储卷很可能仍然存在。彻底清理时，先确认数据不再需要，再手动删除 PVC `storage-mariadb-0`、对应的 PV，以及 DO 上的块存储卷（`doctl compute volume list`）。
- **先删 `MariaDB` 资源，再卸载 CRD：** 卸载 `mariadb-operator-crds` 会删除所有 `MariaDB` 资源。

[↑ 回到目录](#top)

---

<a id="c4"></a>

## 4. 部署Slinky（模式 A：Slurm 运行在 K8S 里）

**目标：** 在 `rs-nyc2-hybrid-solutions` 上部署一套 Slurm 集群：用户登录到登录节点，用 `sbatch/srun` 提交作业，作业在 GPU 节点的 slurmd pod 里**直接运行**（不做容器作业）。集群里有 NVIDIA 和 AMD 两种 GPU，所以用**两个 NodeSet**，各对应一个分区。本章已于 2026-11-19 部署并验证。

依据：slurm-operator 上游文档（`docs/installation.md`、`docs/usage/`，克隆在 `backup/ref/slurm-operator/`）和 chart 1.2.4 的缺省 values（`backup/ref/charts-1.2.4/`，字段名以它为准；仓库 main 分支是 1.4.0-rc1，字段可能不同）。模式 A 的原理和其他模式见 `slurm-k8s.md`。

<a id="c4-1"></a>

### 4.1 前置条件

| 前置条件 | 检查命令 |
|----------|----------|
| K8S 集群 1.36.6（第 1 章），全部节点 Ready | `kubectl get nodes` |
| `slurm` 命名空间和 PVC `do-nfs-pvc`（第 2 章） | `kubectl -n slurm get pvc do-nfs-pvc`（Bound） |
| MariaDB `slurm/mariadb`（第 3 章） | `kubectl -n slurm get mariadb`（READY=True） |
| GPU 资源 `nvidia.com/gpu`、`amd.com/gpu`（集群自带 device plugin） | 见步骤 3 |
| Helm（本环境 v4.3.2） | `helm version --short` |

<a id="c4-2"></a>

### 4.2 目标架构

```
DOKS rs-nyc2-hybrid-solutions (VPC default-nyc2)

rs-cpu-pool（3 节点，管理面）
  ns cert-manager : cert-manager
  ns slinky       : slurm-operator、slurm-operator-webhook
  ns slurm        : slurmctld（PVC 4Gi）、slurmdbd、slurmrestd、login、mariadb-0（第 3 章）

rs-h100-pool（1 节点，污点 nvidia.com/gpu）
  ns slurm        : NodeSet h100  → slurmd pod × 1（独占 1 张 H100），Slurm 节点名 h100-0

rs-mi325-pool（1 节点，污点 amd.com/gpu）
  ns slurm        : NodeSet mi325 → slurmd pod × 1（独占 1 张 MI325X），Slurm 节点名 mi325-0

共享存储：NFS 10.100.0.12，PVC do-nfs-pvc → login 与两个 NodeSet 都挂载到 /shared
```

- 管理组件不需要 nodeSelector：GPU 节点带污点，没有容忍的 pod 会落到 CPU 节点；slurmd 靠各自的 `nodeSelector`（`gpu-brand`）和 `tolerations` 落到对应的 GPU 节点。
- 分区：`h100`、`mi325`，再加一个包含全部节点的 `all`（默认）；用户用 `-p h100` / `-p mi325` 选 GPU 类型。
- 实际资源命名（与上游文档示例一致）：`slurm-controller-0`（StatefulSet `slurm-controller`）、`slurm-restapi-<后缀>`、`slurm-accounting-0`（slurmdbd）、`slurm-login-slinky-<后缀>`（Deployment）、`slurm-worker-<NodeSet 名>-<序号>`；Slurm 节点名是 `<NodeSet 名>-<序号>`。

<a id="c4-3"></a>

### 4.3 版本与镜像

| 项目 | 取值 |
|------|------|
| `slurm-operator` / `slurm` chart | 1.2.4（OCI 仓库里最新的正式版，另有预发布 `1.3.0-rc1`，不使用），固定版本安装 |
| K8S 要求 | 两个 chart 的 `kubeVersion` 都是 `>= 1.29.0-0`；上游兼容矩阵：1.2.X 支持 K8S 1.35 到 1.37；本集群 1.36.6 在范围内 |
| Slurm | chart 的 appVersion 是 26.05，镜像 tag `26.05-ubuntu26.04`，实测 26.05.6；operator 要求最低 Slurm 25.11（chart 注解 `minimum-slurm-version`） |
| cert-manager | 上游文档的安装方式 `oci://quay.io/jetstack/charts/cert-manager`；命令没有固定版本，实际装的是当时最新的 v1.21.3 |

镜像全部是 chart 1.2.4 的缺省值，没有自建：

| 组件 | 镜像 | 说明 |
|------|------|------|
| slurmctld | `ghcr.io/slinkyproject/slurmctld:26.05-ubuntu26.04` | 控制器。values 里还声明了同镜像的 `reconfigure`，但只有 `controller.inplaceReconfigure=true` 才会创建，当前未启用，controller pod 里没有它（2/2 是 slurmctld + logfile） |
| slurmrestd / slurmdbd / login / slurmd | `ghcr.io/slinkyproject/<名>:26.05-ubuntu26.04` | NVIDIA 和 AMD 的 slurmd 共用同一个缺省镜像 |
| logfile、initconf（辅助容器） | `docker.io/library/alpine:latest` | `latest` 未固定版本，会随上游变化 |

**各组件的作用、组件之间的连接关系、slurmctld 的状态目录（PVC `statesave-slurm-controller-0`）见 [basic-concepts.md 第 10 条](basic-concepts.md#components)。** 一行概括：

| 组件 | pod 和端口 | 作用 |
|------|-----------|------|
| slurmctld | `slurm-controller-0`，6817 | 中心调度器，状态存在 PVC `statesave-slurm-controller-0`（4Gi） |
| slurmdbd | `slurm-accounting-0`，6819 | 记账，写入 MariaDB |
| slurmrestd | `slurm-restapi-*`，6820 | REST API，operator 通过它读写 Slurm 状态 |
| login | `slurm-login-slinky-*`，22 | 用户入口（sackd + sshd + sssd），不运行作业 |
| slurmd | `slurm-worker-<NodeSet>-<序号>`，6818 | 计算节点，特权容器，独占 1 张 GPU |

**GPU 在容器里（实测，2026-11-19）：** 用 `ubuntu:24.04` 起 pod 申请 1 张 GPU，以及在运行中的 slurmd pod 里检查：

- **NVIDIA：** `/dev/nvidia0` 等设备都在，`nvidia-smi -L` 显示 `NVIDIA H100 80GB HBM3`，驱动 580.196.07。`nvidia-smi` 和 `libcuda` 等**不是镜像自带的**（同一镜像不申请 GPU 时没有），而是申请 GPU 后由节点上的 NVIDIA 容器运行时从宿主机挂进去的；不含 CUDA 工具包（没有 `nvcc`、cudart、NCCL）。所以 `srun -p h100 --gres=gpu:1 nvidia-smi -L` 能运行，不依赖镜像，也不需要自建镜像。
- **AMD：** 只有设备文件（`/dev/kfd`、`/dev/dri/*`），没有 `rocm-smi`、`rocminfo`；AMD 节点的宿主机上也没有 ROCm 用户态软件，没有可注入的东西。要用 ROCm、RCCL、HIP，**必须自建**在上游 `slurmd` 基础上安装 ROCm 的镜像，再替换 NodeSet 的 `slurmd.image`。原因和对照见 [basic-concepts.md 第 6 条](basic-concepts.md#gpu-userland)。
- 第一阶段用上游镜像足够；需要 CUDA 库、NCCL 或 ROCm 时再自建镜像。

<a id="c4-4"></a>

### 4.4 部署步骤

**步骤 1：命名空间**

``` bash
kubectl create namespace slinky      # operator；slurm 命名空间已在第 2 章创建
```

**步骤 2：cert-manager**（operator webhook 的 TLS 依赖；概念见 [basic-concepts.md 第 1 条](basic-concepts.md#cert-manager)）

``` bash
helm install cert-manager oci://quay.io/jetstack/charts/cert-manager \
  --namespace cert-manager --create-namespace --set crds.enabled=true
kubectl -n cert-manager rollout status deploy --timeout=180s
```

实际结果：v1.21.3，`cert-manager`、`-cainjector`、`-webhook` 3 个 pod 都 Running。

**步骤 3：确认 GPU 资源**（集群自带 device plugin，无需安装）

``` bash
kubectl get nodes -o custom-columns='NAME:.metadata.name,NVIDIA:.status.allocatable.nvidia\.com/gpu,AMD:.status.allocatable.amd\.com/gpu'
```

预期 H100 节点 `NVIDIA=1`、MI325X 节点 `AMD=1`。

**步骤 4：slurm-operator**（概念见 [basic-concepts.md 第 4 条](basic-concepts.md#operator)）

``` bash
helm install slurm-operator oci://ghcr.io/slinkyproject/charts/slurm-operator \
  --version 1.2.4 --set crds.enabled=true --namespace slinky
kubectl -n slinky get pods      # operator、webhook 均 Running
```

`crds.enabled=true` 让 CRD 作为子 chart 一起安装；operator 默认监听所有命名空间。实际结果：

- `slurm-operator` 和 `slurm-operator-webhook` 两个 pod 都 Running（chart 1.2.4 的 webhook 是独立的 Deployment）。
- 6 个 CRD：`accountings`、`controllers`、`loginsets`、`nodesets`、`restapis`、`tokens`（`*.slinky.slurm.net`）；同时创建了 `slurm-operator-webhook` 的 Validating 和 Mutating 两个 webhook 配置。
- cert-manager 为 webhook 创建了 2 个 Issuer（`slurm-operator-webhook-self-issuer`、`-root-issuer`）和 2 个 Certificate（`-root-ca`、`slurm-operator-webhook-ca`），都是 READY=True。

**步骤 5：Slurm 集群**

values 在 `basic/slurm-values.yaml`（每段都有注释）。先离线渲染检查，再安装：

``` bash
helm template slurm oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace slurm -f basic/slurm-values.yaml > /dev/null && echo render-ok
helm install slurm oci://ghcr.io/slinkyproject/charts/slurm \
  --version 1.2.4 --namespace slurm -f basic/slurm-values.yaml
kubectl -n slurm get pods -w
```

实际结果：`render-ok`；`helm install` 成功（release `slurm`，chart 1.2.4，app 26.05）；`slurm` 命名空间里 7 个 pod 约 30 秒内全部 Ready：

| pod | 节点 | 说明 |
|-----|------|------|
| `slurm-controller-0`（2/2）、`slurm-accounting-0`、`slurm-restapi-*`、`slurm-login-slinky-*` | CPU 节点 | slurmctld + logfile、slurmdbd、slurmrestd、登录节点 |
| `slurm-worker-h100-0`（2/2） | `rs-h100-pool-*` | NodeSet h100 |
| `slurm-worker-mi325-0`（2/2） | `rs-mi325-pool-*` | NodeSet mi325 |
| `mariadb-0` | CPU 节点 | 第 3 章的数据库 |

另新增 PVC `statesave-slurm-controller-0`（4Gi，`do-block-storage`，回收策略 **Delete**）和 5 个 Service：`slurm-controller`（6817）、`slurm-accounting`（6819）、`slurm-restapi`（6820）、`slurm-workers-slurm`（6818）、`slurm-login-slinky`（22，ClusterIP）。两个 GPU pod 的运行态导出（带注释，仅供查看，不要 apply）在 `basic/slurm-worker-h100-0.pod.yaml`、`basic/slurm-worker-mi325-0.pod.yaml`。

**PVC `statesave-slurm-controller-0` 是 slurmctld 的状态目录**，保存作业队列、节点和分区状态等，pod 重建或迁移后从这里恢复。它不是手写的 YAML，而是 chart 缺省（`controller.persistence.enabled: true`）经 operator 生成的；**不要关掉它**，回收策略是 Delete，删除 PVC 时状态一起丢失。详细说明（内容、来源、注意点）见 [basic-concepts.md 第 10 条](basic-concepts.md#components)。

<a id="c4-5"></a>

### 4.5 values 说明

`basic/slurm-values.yaml` 的结构和关键配置：

| 段落 | 内容 | 原因 |
|------|------|------|
| `controller` | `GresTypes: gpu`、`ReturnToService: 2` | 声明 gpu 为可调度资源；节点临时失联后自动恢复。chart 缺省按默认 StorageClass 为 slurmctld 创建 4Gi 的 PVC |
| `restapi` | slurmrestd 镜像 | operator 通过它读写 Slurm 状态 |
| `accounting` | `enabled: true`，`storageConfig` 指向 `mariadb` / `slurm_acct_db` / `slurm` | 数据库是第 3 章的 MariaDB，字段与 chart 缺省值一致，显式写出 |
| `configFiles.gres.conf` | 用 `NodeName=` 分开写两种 GPU 的设备路径 | `configFiles` 是整个集群共用的一份配置；AMD 的 `renderD128` 来自探测 pod 的实测 |
| `loginsets.slinky` | 挂载 `/shared`，Service 设为 `ClusterIP` | chart 缺省的 `LoadBalancer` 会创建公网负载均衡器，本方案只在集群内访问 |
| `nodesets.h100`、`nodesets.mi325` | 两个 NodeSet，各 1 个副本 | NVIDIA 与 AMD 的设备路径、资源名、将来的镜像都不同，不能放在一个 NodeSet 里；每个 pod 是一个 Slurm 节点 |
| `slurmd.resources` | `cpu`/`memory` 的 requests = limits，`nvidia.com/gpu: 1` / `amd.com/gpu: 1` | 整张 GPU 分给 pod，Slurm 再通过 `gres.conf`、`Gres` 感知它。CPU 和内存取值是估算（H100 节点可分配 19.85 CPU / 224.7GiB，MI325X 节点 19.85 CPU / 147.5GiB，需留给系统和 DaemonSet） |
| `extraConfMap.Features` | `nvidia` / `amd` | 用户可用 `--constraint=nvidia` 选 GPU 类型 |
| `/dev/shm` 内存卷 16Gi | 挂载到 slurmd | 默认 `/dev/shm` 只有 64MB，GPU 作业会不够 |
| `partitions.all` | 包含所有 NodeSet，`Default: "YES"` | 不指定分区也能提交作业 |

<a id="c4-6"></a>

### 4.6 验证

分阶段验证，前一阶段不通过不进入下一阶段。`slurm-controller-0` 里可以直接执行 Slurm 命令，不用先进登录节点。

``` bash
# 1) 组件就绪
kubectl -n cert-manager get pods; kubectl -n slinky get pods; kubectl -n slurm get pods -o wide; kubectl -n slurm get pvc

# 2) Slurm 视图
C="kubectl -n slurm exec slurm-controller-0 -c slurmctld --"
$C sinfo -N -l                                        # h100-0、mi325-0 idle；分区 all、h100、mi325
$C scontrol show node h100-0  | grep -E "Gres|CPUs|RealMemory"     # Gres=gpu:h100:1
$C scontrol show node mi325-0 | grep -E "Gres|CPUs|RealMemory"     # Gres=gpu:mi325x:1
$C sacctmgr show cluster                              # 能看到本集群，说明 slurmdbd 与数据库连通

# 3) 作业运行（进入登录节点：kubectl -n slurm exec -it <login pod 名> -- bash，pod 名用 kubectl -n slurm get pods | grep login 查）
srun -N2 hostname                                     # 两个节点各返回一次
srun -p h100  --gres=gpu:1 nvidia-smi -L              # 看到 1 张 H100
srun -p mi325 --gres=gpu:1 ls /dev/kfd /dev/dri       # 看到 AMD 设备（镜像没有 rocm-smi）
sacct -X                                              # 作业的记账记录

# 4) 共享存储
echo hi > /shared/slurm-test.txt; srun -N2 cat /shared/slurm-test.txt; rm /shared/slurm-test.txt

# 5) 数据库里出现了表（slurmdbd 首次启动自动建表，之前是空的）
kubectl -n slurm exec mariadb-0 -c mariadb -- sh -c 'mariadb -u root -p"$MARIADB_ROOT_PASSWORD" -e "USE slurm_acct_db; SHOW TABLES;"'

# 6) 异常：删除一个 slurmd pod，operator 应自动重建，节点重新 idle
kubectl -n slurm delete pod slurm-worker-h100-0
```

**实际结果（2026-11-19）：**

| 阶段 | 结果 |
|------|------|
| 1) 组件 | cert-manager 3 个、operator 2 个、`slurm` 命名空间 7 个 pod 全部 Running；controller、restapi、accounting、login 在 CPU 节点，slurmd 各在对应 GPU 节点；PVC 全部 Bound |
| 2) Slurm 视图 | `h100-0`、`mi325-0` 均 idle；分区 `h100`、`mi325`、`all*`（默认）；`Gres=gpu:h100:1`、`gpu:mi325x:1`；Features `h100,nvidia`、`mi325,amd`；`sacctmgr` 显示集群 `slurm_slurm` |
| 3) 作业 | `srun -N2 hostname` 返回 `h100-0`、`mi325-0`；`nvidia-smi -L` 显示 `NVIDIA H100 80GB HBM3`；AMD 节点能看到 `/dev/kfd`、`/dev/dri`；`--constraint=nvidia`、`--constraint=amd` 分别落到 `h100-0`、`mi325-0`；不指定分区落到默认分区 `all` |
| 4) 共享存储 | 登录节点写入的文件两个节点都读到（属主显示 `nobody`） |
| 5) 数据库 | `slurm_acct_db` 里有 34 张表；`sacct -X` 记录了验证作业，`COMPLETED`，`AllocTRES` 内存为 `mem=224G`（两节点合计）、`128G`（h100）、`96G`（mi325） |
| 6) 故障恢复 | 删除 pod 后 operator 自动重建，节点重新 idle；耗时重测见 4.11.4：约 36 秒出现新 pod，45 秒 Ready，46 秒节点 idle |

**实测发现（与预期不同或需要注意）：**

1. **slurmd 是特权容器：** `privileged: true` 加 `BPF`、`NET_ADMIN`、`SYS_ADMIN`、`SYS_RESOURCE`、`SYS_NICE` 能力。不是我们在 values 里设置的，是 operator 代码写死的（`internal/builder/workerbuilder/worker_app.go`），会看到宿主机的全部设备。
2. **AMD 节点的 slurmd 看到 8 个 `card` 和 8 个 `renderD` 设备：** 这是上一条的结果（非特权的探测 pod 只看到 1 个）。K8S 只暴露 1 张 GPU（`amd.com/gpu: 1`）；KFD 拓扑里只有 1 个 GPU 节点，`card1` 到 `card7` 没有厂商和设备属性，不像真实 GPU（推断）。NVIDIA 节点的特权容器只看到 `nvidia0`。
3. **Slurm 登记的内存是宿主机的：** `RealMemory` 为 241615（h100）和 160975（mi325）MB，而 pod 内存限制是 128Gi 和 96Gi；`CPUTot=20` 但 `CPUEfctv=16`（等于 pod 的 CPU 限制）。作业的 `AllocTRES` 内存却与 pod 限制一致。线索是 operator 给 slurmd 传了环境变量 `POD_CPUS=16` 和 `POD_MEMORY`（MB，h100 为 131072，mi325 为 98304），应该是 slurmd 按 pod 限制计算可用资源的依据（推断，见 pod YAML 里的注释）。所以节点登记的内存与实际可用不一致，申请超过 pod 限制的内存会怎样没有测；需要时在 NodeSet 的 `extraConfMap` 里显式声明 `RealMemory`。
4. **作业以 root 运行：** 登录节点里是 root，没有普通用户。
5. **节点的 Features 自动包含 NodeSet 名：** `h100,nvidia`、`mi325,amd` 里的 `h100`、`mi325` 是自动加的。

<a id="c4-7"></a>

### 4.7 使用、扩缩容和升级

**怎么访问（本集群）：** 访问入口对照、典型流程、REST API、SSH、用户身份的说明见 [basic-concepts.md 第 8 条](basic-concepts.md#usage)，这里只列本集群的状态：

| 方式 | 命令 | 状态 |
|------|------|------|
| `kubectl exec` 进登录节点（主要方式） | `kubectl -n slurm exec -it <login pod 名> -- bash` | 已验证 |
| 在 controller 里执行（管理员） | `kubectl -n slurm exec slurm-controller-0 -c slurmctld -- sinfo` | 已验证 |
| REST API（集群内） | 登录节点里 `scontrol token` 生成 JWT，请求 `http://slurm-restapi:6820/slurm/v0.0.45/...` | 已验证，作业可提交 |
| SSH 到登录节点 | 设置 `loginsets.slinky.rootSshAuthorizedKeys` 并把 Service 改成 `LoadBalancer`（会创建公网负载均衡器） | 未开启 |

登录后是标准的 Slurm 命令行；脚本和数据放在 `/shared`；用 `-p h100` / `-p mi325` 和 `--gres=gpu:1` 选 GPU。用户身份缺省只有 root（作业也以 root 运行），NFS 把 root 写入映射为 `nobody`，登录节点是 pod，重启后不在 `/shared` 里的内容会丢失（`basic-concepts.md` 8.5、8.7）。当前方案适合**管理员和少数可信用户**做验证和实验；要给多个研究人员用，还需要补 SSH、用户账号管理和 `/shared` 下的目录与权限规划。

**扩缩容：** 原理见 [basic-concepts.md 第 9 条](basic-concepts.md#scaling)，完整的扩容实验和命令见 4.11。

| 方式 | 命令 |
|------|------|
| 直接伸缩 | `kubectl -n slurm scale nodeset/slurm-worker-h100 --replicas=<N>` |
| 修改 values | 改 `basic/slurm-values.yaml` 里对应 NodeSet 的 `replicas`，再 `helm upgrade`（`kubectl scale` 改的是线上对象，与 values 不同步，长期调整请改 values） |

要点：

- **上限 = 该类型的 GPU 节点数**（每个 slurmd pod 独占 1 张整卡，每个 K8S 节点最多一个 slurmd pod）。只加副本不加节点，新 pod 会一直 `Pending`（实测：唯一的 H100 节点上 CPU、内存、GPU 都不够）；要扩大必须先增加节点池里的节点（需要 GPU 配额）。
- **缩容是安全的：** operator 先 drain 节点，等作业跑完再删 pod（用运行中的作业验证过，见 4.11.3）。
- **缩到 0：** 约 36 秒后 pod 全部删除；Slurm 里的节点记录保留为 `drain`；缩到 0 期间提交的作业保持 `PD`，节点回来后自动 `idle`、作业自动运行（实测）。缩到 0 不会释放 GPU 节点。
- **没有自动伸缩：** 三个节点池的 `auto_scale` 都未设置，没有安装 Prometheus、KEDA 和 HPA。
- controller 高可用需要 `controller.ha.enabled=true` 和 RWX 的 PVC（上游 README），其他组件目前都是 1 个副本，都没有测试。

**升级：** operator、`slurm` chart、镜像 tag 一起规划，先看 chart 的 `UPGRADE.md`。

<a id="c4-8"></a>

### 4.8 暂不做的内容与风险

**暂不做：** 容器作业（pyxis，要特权，见 `slurm-k8s.md` 3.6）；记账策略（账户、用户、QoS、fairshare 没有配置，需要时用 `sacctmgr`）；监控（管理节点资源有限，暂不装 kube-prometheus-stack，DOKS 已有 DCGM 和 AMD 指标 exporter）；自建 CUDA/ROCm 镜像；多节点 NCCL/RCCL（每种 GPU 只有 1 个节点，也未确认 `gpu-h100x1`、`gpu-mi325x1` 有没有 fabric 网卡）；GPU 节点 NFS 的 MTU 调优（见 2.5）；用户身份和 SSH（见 4.7）。

**主要风险：**

1. **AMD 设备权限：** `/dev/kfd`、`/dev/dri/renderD128` 是 `crw-rw----`，属组 991。目前作业以 root 运行没问题；将来以普通用户运行时，该用户必须属于这个组才能访问 GPU（未测）。NVIDIA 设备是 `crw-rw-rw-`，没有这个问题。
2. **资源视图不一致：** 见 4.6 的实测发现 3，需要时显式声明 `RealMemory`。
3. **slurmd 是特权容器：** operator 写死，不是配置项（4.6 发现 1）。
4. **文件属主：** NFS 的 root 映射；Slurm 用户的 uid 要和 NFS 上现有目录（如 uid 1001 的 `rshue`）规划一致。
5. **管理节点余量：** 每台约 3.9 CPU / 13.3GiB，部署后各约 0.5 到 0.8 核、0.6 到 1.1GiB 的 requests，仍有大量余量；这些 Slinky 组件的 chart 缺省没设资源限制，高负载时可能互相争抢。增加组件前先用 `kubectl describe node` 看已分配量。
6. **记账数据库：** MariaDB 单实例、无备份、无高可用；数据库不可用时记账功能不可用（对作业调度本身的影响未实测）。slurmdbd 不配置 TLS 即可连接，是否使用 TLS 未验证（[basic-concepts.md 第 5 条](basic-concepts.md#mariadb-tls)）。
7. **版本字段：** 升级 chart 版本时重新核对字段，先用 `helm template` 渲染检查（步骤 5 已包含）。

<a id="c4-9"></a>

### 4.9 回滚

``` bash
helm uninstall slurm -n slurm
helm uninstall slurm-operator -n slinky
helm uninstall cert-manager -n cert-manager
kubectl delete ns slinky cert-manager
```

- 第 3 章的 MariaDB 不在这个回滚范围内，需要时按 3.8 单独清理。
- `slurm` 命名空间里还有第 2 章的 PVC 和第 3 章的 MariaDB，不要整个删除，只清理 Slurm 相关资源。controller 的 PVC 在 `helm uninstall` 后可能保留，需要时手动删除。
- NFS 上的数据不受影响（PV 回收策略为 `Retain`）。

<a id="c4-10"></a>

### 4.10 GPU 故障检测与处理（现状与方案）

机制和原理（三层检测、K8S 与 Slurm 如何联动、DOKS 自动修复）见 [basic-concepts.md 第 7 条](basic-concepts.md#fault-handling)。本节只记录本集群的现状、示例文件、方案和手工检查命令。"现状"都在集群里实际查过；"方案"尚未实施，也没有注入故障测试过。

**现状：**

| 环节 | 现状 |
|------|------|
| 检测 | 有 K8S 节点状态、DOKS 的 `NvidiaGpuReady`/`AmdGpuReady`、device plugin 的 GPU 健康状态、DCGM 和 AMD exporter；**没有** Prometheus、告警系统和 Node Problem Detector |
| Slurm 健康检查 | `HealthCheckProgram` 未配置；`SlurmdTimeout=300` 秒，`ReturnToService=2` |
| K8S 到 Slurm 的联动 | operator 的 `propagatedNodeConditions` 为空；没有东西去 cordon 故障节点 |
| 自动替换节点 | DOKS 自动修复的 CRD 已存在，但没有创建配置对象，**处于关闭状态** |

| 故障 | 现状 |
|------|------|
| GPU 节点宕机 | K8S 标记 NotReady，Slurm 约 5 分钟后标记 DOWN；没有任何东西替换节点，需要人工处理 |
| 节点正常但 GPU 出错 | 只有 device plugin 对部分错误有反应；Slurm 不知道，没有告警，作业可能反复失败 |
| 作业运行中节点故障 | 作业会失败，是否自动重排没有测 |

**示例文件（未应用）：** `basic/node-remediation.example.yaml` 对两个 GPU 节点池各写了一条规则：`Ready=False` 持续 10 分钟 → `cordon-drain-replace`，`inFlightLimit: 1`，`startupGracePeriod: 20m`；自定义 GPU 状态的规则以注释形式给出。已用 `kubectl apply --dry-run=server` 校验通过，**没有应用**。开启前要想清楚：替换节点会中断该节点上的 slurmd pod 和运行中的作业，新节点创建也需要时间；本集群每种 GPU 只有 1 个节点，替换期间该类型的算力为零。

**方案（分阶段，未实施）：**

1. **Slurm 侧加健康检查：** `HealthCheckProgram` 周期性运行 `nvidia-smi` 或 `rocm-smi`，失败就 drain 节点。脚本放哪里、镜像里有没有这些命令（上游 slurmd 镜像没有 `rocm-smi`）需要另外设计。
2. **把 GPU 故障变成 K8S 节点状态：** 装 Node Problem Detector 加自定义 GPU 检查，设置自定义状态；再开启 DOKS 自动节点修复（见示例文件），并给 operator 配 `propagatedNodeConditions`，让 Slurm 的 drain 原因里带上这个状态。
3. **监控告警：** 安装 Prometheus 等，用现有的 DCGM 和 AMD exporter 指标做告警；装之前先评估管理节点余量。

**手工检查命令：**

``` bash
kubectl get node <GPU 节点名> -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}{"\n"}{end}'    # 节点状态（含 DOKS 的 GPU 状态）
kubectl -n slurm get pod slurm-worker-h100-0 -o jsonpath='{.status.containerStatuses[?(@.name=="slurmd")].allocatedResourcesStatus}{"\n"}'   # GPU 设备健康
kubectl -n slurm exec slurm-controller-0 -c slurmctld -- sinfo -R                                                  # down / drain 的节点和原因
kubectl -n slurm exec slurm-controller-0 -c slurmctld -- scontrol show node h100-0 | grep -E "State|Reason"
kubectl get events --field-selector involvedObject.kind=NodeRemediationConfig                                     # 自动修复事件（开启后）
```

<a id="c4-11"></a>

### 4.11 扩容实验：增加一个 H100 节点

**目的：** 验证 Slurm 集群能真正扩容：加一个 GPU 节点后，`h100` 分区从 1 个节点变成 2 个，并验证扩容、缩容过程中作业和节点状态的变化。实验日期 2026-11-19。原理见 [basic-concepts.md 第 9 条](basic-concepts.md#scaling)，关键命令见 4.11.7。

#### 4.11.1 准备

| 项目 | 内容 |
|------|------|
| 做了什么 | 你在节点池 `rs-h100-pool` 里临时增加了 1 个 H100 节点（具体命令未记录） |
| 新节点 | `rs-h100-pool-3a9y2g`，创建于 2026-11-19 18:03:51 UTC，`Ready`，`allocatable` 里 `nvidia.com/gpu: 1`（集群自带的 device plugin 在新节点上自动就绪） |
| 实验前 | NodeSet `slurm-worker-h100` 1 个副本，Slurm 里只有 `h100-0` |
| 要改配置吗 | **不需要。** `gres.conf` 的规则 `NodeName=h100-[0-9]` 自动匹配新节点 `h100-1`，Features 和 GRES 沿用 NodeSet 的设置 |

扩容分两层：先增加 K8S 节点，再把 NodeSet 的 `replicas` 加 1。只做第二步而没有新节点时，新 pod 会一直 `Pending`。

#### 4.11.2 扩容：1 个副本到 2 个

| 观察 | 结果 |
|------|------|
| 调度 | 新 pod `slurm-worker-h100-1` 落在新节点上（反亲和不允许与 `h100-0` 同节点） |
| 耗时 | pod 对象 3 秒创建，**13 秒 Ready，14 秒 Slurm 节点 `h100-1` 变 `idle`**；新节点上拉取 slurmd 镜像（约 321MB）用了 6.1 秒 |
| Slurm 视图 | `h100-1` 同时属于分区 `h100` 和 `all`；`Gres=gpu:h100:1`；Features `h100,nvidia`；`CPUEfctv=16`；`RealMemory=241615`（宿主机内存，与 `h100-0` 一样） |
| GPU | `srun -N2 -p h100 --gres=gpu:1 nvidia-smi -L` 在两个节点上看到**两张不同的 H100**（UUID 不同） |
| 并行作业 | 同时提交 3 个各占 1 张 GPU、运行 25 秒的作业：作业 1、2 同时分别在 `h100-0`、`h100-1` 上运行，作业 3 `PENDING`（`Resources`），前面的结束后在 `h100-0` 上运行 |

> **计时说明：** 第一次扩容时我的轮询脚本有误（等待 `containerStatuses` 里出现两个 `true`，但那里只有 `slurmd` 一个容器，`logfile` 是 init 容器），误报 283 秒；pod 自己的 `Ready` 时间戳是约 13 秒，第二次改用 `kubectl wait` 复测也是 13 秒。早先文档里的"约 2 分钟""212 秒"是同一个问题，已更正。

#### 4.11.3 缩容：2 个副本到 1 个

**节点上有运行中的作业：** 在 `h100-1` 上提交一个 90 秒的作业，作业运行期间缩回 1 个副本：

| 时间 | pod `h100-1` | Slurm 节点 `h100-1` | 作业 |
|------|--------------|---------------------|------|
| +1 秒 | Running | `drng`（draining，不再接新作业） | RUNNING |
| +87 秒 | Running | `drng` | 结束 |
| +94 秒 | Running | `drain` | — |
| +108 秒 | **被删除** | `drain`，原因 `slurm-operator: Pod is terminating` | — |

作业完整跑完（`COMPLETED`、`0:0`，1 分 31 秒），没有被打断：operator 先 drain 节点，**等作业跑完**再删 pod。**空闲节点缩容**约 10 秒 pod 被删除（4.7 的"缩到 0"约 36 秒是另一次测量，两次耗时不同，原因没有查）。

**Slurm 里的节点记录会保留：** pod 删除后 `h100-1` 仍在 `sinfo` 里，状态 `drain`（缺省 `pruneSlurmNodeRecords: Never`）。再次扩容时这条记录被**重用**，节点自动回到 `idle`，不用手工 `resume`（实测）；不再使用时可以 `scontrol delete nodename=h100-1` 清理（动态节点，实测成功）。

#### 4.11.4 其他实测

| 场景 | 结果 |
|------|------|
| 删除运行中的 pod `slurm-worker-h100-1` | operator 重建：约 36 秒出现新 pod（旧 pod 优雅终止期间），**45 秒 Ready，46 秒节点回到 `idle`** |
| 再次扩容（重用残留记录） | 13 秒 Ready，节点自动 `idle` |

#### 4.11.5 结论

- **扩容只需两步：** 增加 K8S 节点，再把 `replicas` 加 1；本方案的 values 不用改，新节点上的 slurmd 自动注册为 `h100-1`，调度、GPU 分配、`/shared`、记账都正常。
- **规模上限受 `gres.conf` 规则限制：** `NodeName=h100-[0-9]` 只覆盖 `h100-0` 到 `h100-9`，超过 10 个节点要改规则（推断，未测）。
- **缩容安全：** 先 drain，等作业结束再删 pod。
- **没有测试：** 超过 2 个节点；节点间的多节点 GPU 通信（NCCL 等）；K8S 节点本身的删除。

#### 4.11.6 实验后的状态

NodeSet `slurm-worker-h100` 已恢复为 1 个副本，Slurm 里只有 `h100-0` 和 `mi325-0`（`h100-1` 的残留记录已删除）。你临时加的 K8S 节点已由你删除（具体做法未记录）；我核对过：节点池恢复为 1 个节点，5 个节点（3 个 CPU、1 个 H100、1 个 MI325X）都 Ready，`slurm` 命名空间的 7 个 pod、两个 NodeSet 和 3 个 PV 都正常，`srun -N2 hostname` 返回 `h100-0` 和 `mi325-0`。

#### 4.11.7 扩容的关键命令汇总

除标注"未执行"的以外，都是本实验里实际用过的。

``` bash
# 1. 扩容前检查
kubectl -n slurm get nodesets
kubectl get nodes -L doks.digitalocean.com/node-pool
doctl kubernetes cluster node-pool list rs-nyc2-hybrid-solutions --format Name,Size,Count,Nodes

# 2. 增加 K8S 节点（K8S 一侧）。语法已用 --help 核对；本次实验的节点由你手工增加，此命令未在实验中执行
doctl kubernetes cluster node-pool update rs-nyc2-hybrid-solutions rs-h100-pool --count 2
kubectl get nodes -l doks.digitalocean.com/node-pool=rs-h100-pool                       # 等新节点 Ready
kubectl get nodes -o custom-columns='NAME:.metadata.name,NVIDIA:.status.allocatable.nvidia\.com/gpu'   # 新节点显示 1，才能调度申请 GPU 的 pod
#    doctl 的 node-pool update 还支持 --auto-scale --min-nodes <n> --max-nodes <n>（节点池自动伸缩，本实验没用）

# 3. 增加 Slurm 节点（Slurm 一侧）
kubectl -n slurm scale nodeset/slurm-worker-h100 --replicas=2
kubectl -n slurm wait --for=condition=Ready pod/slurm-worker-h100-1 --timeout=300s     # 实测 13 秒
kubectl -n slurm get pods -l app.kubernetes.io/instance=slurm-worker-h100 -o wide      # 新 pod 应落在新节点上
kubectl -n slurm exec slurm-controller-0 -c slurmctld -- sinfo -N -o "%N %P %t %G %f"  # h100-1 应为 idle

# 4. 验证（在登录节点里）
srun -N2 -p h100 --gres=gpu:1 sh -c 'echo $(hostname): $(nvidia-smi -L)'              # 两个节点各一张不同的 H100
for n in 1 2 3; do sbatch -p h100 --gres=gpu:1 -J par$n -o /dev/null --wrap="hostname; sleep 25"; done
squeue -o "%.6i %.8j %.9P %.8T %.10N %r"                                               # 2 个 RUNNING，1 个 PENDING（Resources）

# 5. 缩容（Slurm 一侧，先于缩小节点池）
sbatch -p h100 -w h100-1 --gres=gpu:1 -J scalein-test -o /dev/null --wrap="hostname; sleep 90"   # （可选）先放一个 90 秒作业
kubectl -n slurm scale nodeset/slurm-worker-h100 --replicas=1
kubectl -n slurm exec slurm-controller-0 -c slurmctld -- sinfo -N -h -n h100-1 -o "%t"   # drng → drain
kubectl -n slurm get pod slurm-worker-h100-1                                          # 作业结束后才被删除
kubectl -n slurm exec slurm-controller-0 -c slurmctld -- scontrol delete nodename=h100-1   # （可选）清理残留记录

# 6. 缩小 K8S 节点池（未执行）。先确认要删的节点上没有 slurmd pod：kubectl -n slurm get pods -o wide | grep h100
doctl kubernetes cluster node-pool update rs-nyc2-hybrid-solutions rs-h100-pool --count 1        # 删哪个节点由 DOKS 决定
doctl kubernetes cluster node-pool delete-node rs-nyc2-hybrid-solutions rs-h100-pool <节点 ID>    # 删指定节点，缺省先 drain
```

> 等 pod 就绪请用 `kubectl wait`，不要用 `containerStatuses` 里 `true` 的个数判断：`logfile` 是 init 容器，不在 `containerStatuses` 里，pod 显示 `2/2` 而 `containerStatuses` 只有 `slurmd` 一个，并不矛盾。第 6 步两条命令都没有执行过；用 `--count` 缩小时被删的是哪个节点由 DOKS 决定，要保证删的是新增的那个，用 `delete-node`。

观察用的命令：

``` bash
kubectl -n slurm get events --sort-by=.lastTimestamp | tail -20
kubectl -n slurm describe pod slurm-worker-h100-1 | sed -n '/Events:/,$p'
kubectl -n slurm logs slurm-worker-h100-1 -c slurmd | head -40
```

[↑ 回到目录](#top)

---

<a id="appendix-resources"></a>

## 附录：各命名空间的资源清单

本节是 2026-11-19 19:40 UTC 从集群取的实时快照（`kubectl get ... -o json` 生成）：四个由本文档部署创建的命名空间里有什么资源，其中 pod 都标明了运行在哪个节点上。pod 名里的随机后缀、年龄会随重建变化，以实际为准。`kube-system` 里是 DOKS 自带组件，不在此列。

### 节点上的 pod 汇总

| 节点 | 节点池 | 本文档部署的 pod |
|------|--------|------------------|
| `rs-cpu-pool-3a0dw0` | rs-cpu-pool | `cert-manager/cert-manager-cainjector-7c84589448-rqdhz`、`cert-manager/cert-manager-webhook-7949787cd9-mw792`、`slinky/slurm-operator-5f4db484b4-dvr8z`、`slurm/slurm-login-slinky-68cdd55b74-mzntz`、`slurm/slurm-restapi-64c7f7bcf9-g5gdz` |
| `rs-cpu-pool-3a0dwd` | rs-cpu-pool | `cert-manager/cert-manager-55bb6b47cf-pcz9b`、`mariadb/mariadb-operator-6787d74f57-dqd49`、`mariadb/mariadb-operator-cert-controller-78847f566f-9tqgk`、`mariadb/mariadb-operator-webhook-d54dcd89f-x48jj`、`slinky/slurm-operator-webhook-d9897fcc8-pg854`、`slurm/mariadb-0`、`slurm/slurm-accounting-0`、`slurm/slurm-controller-0` |
| `rs-cpu-pool-3a1rrc` | rs-cpu-pool | 无 |
| `rs-h100-pool-3a0dw1` | rs-h100-pool | `slurm/slurm-worker-h100-0` |
| `rs-mi325-pool-3a0dwz` | rs-mi325-pool | `slurm/slurm-worker-mi325-0` |

### 命名空间 `slurm`（Slurm 集群和 MariaDB 实例、NFS 的 PVC）

**Pod（7 个）：**

| Pod | 就绪 | 状态 | 运行节点 | 节点池 | Pod IP | 重启 | 年龄 |
|-----|------|------|----------|--------|--------|------|------|
| `mariadb-0` | 1/1 | Running | `rs-cpu-pool-3a0dwd` | rs-cpu-pool | 10.153.0.203 | 0 | 17h20m |
| `slurm-accounting-0` | 1/1 | Running | `rs-cpu-pool-3a0dwd` | rs-cpu-pool | 10.153.0.238 | 0 | 16h00m |
| `slurm-controller-0` | 2/2 | Running | `rs-cpu-pool-3a0dwd` | rs-cpu-pool | 10.153.0.147 | 0 | 16h00m |
| `slurm-login-slinky-68cdd55b74-mzntz` | 1/1 | Running | `rs-cpu-pool-3a0dw0` | rs-cpu-pool | 10.153.0.41 | 0 | 16h00m |
| `slurm-restapi-64c7f7bcf9-g5gdz` | 1/1 | Running | `rs-cpu-pool-3a0dw0` | rs-cpu-pool | 10.153.0.87 | 0 | 16h00m |
| `slurm-worker-h100-0` | 2/2 | Running | `rs-h100-pool-3a0dw1` | rs-h100-pool | 10.153.1.185 | 0 | 15h31m |
| `slurm-worker-mi325-0` | 2/2 | Running | `rs-mi325-pool-3a0dwz` | rs-mi325-pool | 10.153.1.3 | 0 | 15h59m |

**工作负载、Service、存储：**

| 类型 | 名称 | 说明 |
|------|------|------|
| Deployment | `slurm-login-slinky` | 副本 1/1 |
| Deployment | `slurm-restapi` | 副本 1/1 |
| StatefulSet | `mariadb` | 副本 1/1 |
| StatefulSet | `slurm-accounting` | 副本 1/1 |
| StatefulSet | `slurm-controller` | 副本 1/1 |
| Service | `mariadb` | ClusterIP，10.100.99.236，3306/TCP |
| Service | `mariadb-internal` | ClusterIP，headless，3306/TCP |
| Service | `slurm-accounting` | ClusterIP，10.100.120.241，6819/TCP |
| Service | `slurm-controller` | ClusterIP，10.100.110.12，6817/TCP |
| Service | `slurm-login-slinky` | ClusterIP，10.100.126.19，22/TCP |
| Service | `slurm-restapi` | ClusterIP，10.100.108.13，6820/TCP |
| Service | `slurm-workers-slurm` | ClusterIP，headless，6818/TCP |
| PVC | `do-nfs-pvc` | Bound，100Gi，ReadWriteMany，无 StorageClass，卷 do-nfs-pv |
| PVC | `statesave-slurm-controller-0` | Bound，4Gi，ReadWriteOnce，do-block-storage，卷 pvc-e3a73b41-68dc-4c99-b4bf-96b64269d920 |
| PVC | `storage-mariadb-0` | Bound，10Gi，ReadWriteOnce，do-block-storage-retain，卷 pvc-bcbc1c75-a738-41fd-b0e8-0ce6edc61344 |
| PodDisruptionBudget | `slurm-workers-pdb-slurm` | maxUnavailable 0 |

**自定义资源（CR）：**

| 类型 | 名称 |
|------|------|
| databases | `mariadb-database` |
| grants | `mariadb-mariadb-sys-global-priv`、`mariadb-user-all` |
| mariadbs | `mariadb` |
| users | `mariadb-mariadb-sys`、`mariadb-user` |
| accountings | `slurm` |
| controllers | `slurm` |
| loginsets | `slurm-login-slinky` |
| nodesets | `slurm-worker-h100`、`slurm-worker-mi325` |
| restapis | `slurm` |

**配置、密钥、账号、权限：**

| 类型 | 数量 | 名称 |
|------|------|------|
| ConfigMap | 7 | `kube-root-ca.crt`、`mariadb-config`、`mariadb-config-default`、`mariadb-config-tls`、`slurm-config`、`slurm-config-extra`、`slurm-login-slinky-ssh-config` |
| Secret | 13 | `internal-mariadb`、`mariadb-ca`、`mariadb-ca-bundle`、`mariadb-client-cert`、`mariadb-password`、`mariadb-root`、`mariadb-server-cert`、`sh.helm.release.v1.slurm.v1`、`slurm-accounting`、`slurm-auth-jwt`、`slurm-auth-slurm`、`slurm-login-slinky-ssh-host-keys`、`slurm-sssd-conf` |
| ServiceAccount | 2 | `default`、`mariadb` |

### 命名空间 `slinky`（slurm-operator）

**Pod（2 个）：**

| Pod | 就绪 | 状态 | 运行节点 | 节点池 | Pod IP | 重启 | 年龄 |
|-----|------|------|----------|--------|--------|------|------|
| `slurm-operator-5f4db484b4-dvr8z` | 1/1 | Running | `rs-cpu-pool-3a0dw0` | rs-cpu-pool | 10.153.0.97 | 0 | 16h00m |
| `slurm-operator-webhook-d9897fcc8-pg854` | 1/1 | Running | `rs-cpu-pool-3a0dwd` | rs-cpu-pool | 10.153.0.182 | 0 | 16h00m |

**工作负载、Service、存储：**

| 类型 | 名称 | 说明 |
|------|------|------|
| Deployment | `slurm-operator` | 副本 1/1 |
| Deployment | `slurm-operator-webhook` | 副本 1/1 |
| Service | `slurm-operator` | ClusterIP，headless，8080/TCP,8081/TCP |
| Service | `slurm-operator-webhook` | ClusterIP，10.100.124.233，443/TCP,8081/TCP |

**自定义资源（CR）：**

| 类型 | 名称 |
|------|------|
| certificaterequests | `slurm-operator-webhook-ca-1`、`slurm-operator-webhook-root-ca-1` |
| certificates | `slurm-operator-webhook-ca`、`slurm-operator-webhook-root-ca` |
| issuers | `slurm-operator-webhook-root-issuer`、`slurm-operator-webhook-self-issuer` |

**配置、密钥、账号、权限：**

| 类型 | 数量 | 名称 |
|------|------|------|
| ConfigMap | 1 | `kube-root-ca.crt` |
| Secret | 3 | `sh.helm.release.v1.slurm-operator.v1`、`slurm-operator-webhook-ca`、`slurm-operator-webhook-root-ca` |
| ServiceAccount | 3 | `default`、`slurm-operator`、`slurm-operator-webhook` |

### 命名空间 `mariadb`（mariadb-operator）

**Pod（3 个）：**

| Pod | 就绪 | 状态 | 运行节点 | 节点池 | Pod IP | 重启 | 年龄 |
|-----|------|------|----------|--------|--------|------|------|
| `mariadb-operator-6787d74f57-dqd49` | 1/1 | Running | `rs-cpu-pool-3a0dwd` | rs-cpu-pool | 10.153.0.161 | 0 | 17h22m |
| `mariadb-operator-cert-controller-78847f566f-9tqgk` | 1/1 | Running | `rs-cpu-pool-3a0dwd` | rs-cpu-pool | 10.153.0.141 | 0 | 17h22m |
| `mariadb-operator-webhook-d54dcd89f-x48jj` | 1/1 | Running | `rs-cpu-pool-3a0dwd` | rs-cpu-pool | 10.153.0.196 | 0 | 17h22m |

**工作负载、Service、存储：**

| 类型 | 名称 | 说明 |
|------|------|------|
| Deployment | `mariadb-operator` | 副本 1/1 |
| Deployment | `mariadb-operator-cert-controller` | 副本 1/1 |
| Deployment | `mariadb-operator-webhook` | 副本 1/1 |
| Service | `mariadb-operator-webhook` | ClusterIP，10.100.107.183，443/TCP |

**配置、密钥、账号、权限：**

| 类型 | 数量 | 名称 |
|------|------|------|
| ConfigMap | 2 | `kube-root-ca.crt`、`mariadb-operator-env` |
| Secret | 3 | `mariadb-operator-webhook-ca`、`mariadb-operator-webhook-cert`、`sh.helm.release.v1.mariadb-operator.v1` |
| ServiceAccount | 4 | `default`、`mariadb-operator`、`mariadb-operator-cert-controller-cert-controller`、`mariadb-operator-webhook` |
| Role | 2 | `mariadb-operator`、`mariadb-operator-cert-controller` |
| RoleBinding | 2 | `mariadb-operator`、`mariadb-operator-cert-controller` |

### 命名空间 `cert-manager`（cert-manager）

**Pod（3 个）：**

| Pod | 就绪 | 状态 | 运行节点 | 节点池 | Pod IP | 重启 | 年龄 |
|-----|------|------|----------|--------|--------|------|------|
| `cert-manager-55bb6b47cf-pcz9b` | 1/1 | Running | `rs-cpu-pool-3a0dwd` | rs-cpu-pool | 10.153.0.204 | 0 | 16h02m |
| `cert-manager-cainjector-7c84589448-rqdhz` | 1/1 | Running | `rs-cpu-pool-3a0dw0` | rs-cpu-pool | 10.153.0.16 | 0 | 16h02m |
| `cert-manager-webhook-7949787cd9-mw792` | 1/1 | Running | `rs-cpu-pool-3a0dw0` | rs-cpu-pool | 10.153.0.122 | 0 | 16h02m |

**工作负载、Service、存储：**

| 类型 | 名称 | 说明 |
|------|------|------|
| Deployment | `cert-manager` | 副本 1/1 |
| Deployment | `cert-manager-cainjector` | 副本 1/1 |
| Deployment | `cert-manager-webhook` | 副本 1/1 |
| Service | `cert-manager` | ClusterIP，10.100.120.231，9402/TCP |
| Service | `cert-manager-cainjector` | ClusterIP，10.100.107.232，9402/TCP |
| Service | `cert-manager-webhook` | ClusterIP，10.100.115.188，443/TCP,9402/TCP |

**配置、密钥、账号、权限：**

| 类型 | 数量 | 名称 |
|------|------|------|
| ConfigMap | 1 | `kube-root-ca.crt` |
| Secret | 2 | `cert-manager-webhook-ca`、`sh.helm.release.v1.cert-manager.v1` |
| ServiceAccount | 4 | `cert-manager`、`cert-manager-cainjector`、`cert-manager-webhook`、`default` |
| Role | 1 | `cert-manager-webhook:dynamic-serving` |
| RoleBinding | 1 | `cert-manager-webhook:dynamic-serving` |

### 说明

- `Secret` 只列名称，不含内容。`kube-root-ca.crt`（ConfigMap）和 `default`（ServiceAccount）是每个命名空间自带的；`CiliumEndpoint` 是 CNI 为 pod 自动生成的，没有列出。
- 集群级的资源（CRD、webhook 配置、ClusterRole、PV 等）不属于任何命名空间，见第 3 章 3.5 和总览的"存储"表。
- `slinky` 命名空间里的 `certificates`、`issuers`、`certificaterequests` 是 cert-manager 为 operator 的 webhook 创建的资源（见 [basic-concepts.md 第 1 条](basic-concepts.md#cert-manager)）。
- 重新生成这份清单：`python3 basic/gen-resource-appendix.py`（输出 Markdown，从集群实时读取，只读不改动）；或直接用 `kubectl get pods -A -o wide`、`kubectl -n <命名空间> get all,cm,secret,pvc,sa` 查看。

[↑ 回到目录](#top)

---

<a id="appendix"></a>

## 附录：参考链接

| 链接 | 说明 |
|------|------|
| [DO-FDE/slinky-on-doks：MANUAL-INSTALL-GUIDE.md](https://github.com/DO-FDE/slinky-on-doks/blob/main/MANUAL-INSTALL-GUIDE.md) | 在 DOKS 上部署 Slinky 的手动安装指南（kubectl/helm 步骤） |
| [SlinkyProject/slurm-operator](https://github.com/SlinkyProject/slurm-operator) | Slinky 的 Slurm operator 仓库（文档、Helm chart、兼容矩阵） |
| [DOKS Changelog](https://docs.digitalocean.com/products/kubernetes/details/changelog/) | DigitalOcean Kubernetes 版本与功能更新记录 |
| [Getting Started with Slinky on DigitalOcean Kubernetes](https://www.digitalocean.com/community/tutorials/getting-started-with-slinky-on-digitalocean-kubernetes) | DigitalOcean 社区教程：在 DOKS 上开始使用 Slinky |
| [Slurm Workload Manager：Overview](https://slurm.schedmd.com/overview.html) | Slurm 官方文档概述 |
| [How to Configure Automatic Node Remediation for DOKS](https://docs.digitalocean.com/products/kubernetes/how-to/configure-automatic-node-remediation/) | DOKS 自动节点修复（公有预览），4.10 和 [basic-concepts.md 第 7 条](basic-concepts.md#fault-handling)依据 |


[↑ 回到目录](#top)