<a id="top"></a>

# Slinky Lab：Slurm over Kubernetes 实操笔记

> 在 DigitalOcean Kubernetes（DOKS）上部署 [Slinky](https://github.com/SlinkyProject/slurm-operator)（Slurm on Kubernetes，模式 A）的完整实操记录：从创建集群到跑通 GPU 作业——**包括 pyxis + enroot 容器作业**。所有结论都来自真实部署与实验，标注"推断""未实测"的内容是未经本集群验证的。

**三套集群，同一套方法：**

| | basic（nyc2） | medium（sfo2） | containerized-jobs POC（sfo2） |
|---|---|---|---|
| GPU | 1×H100 单卡 + 1×MI325X 单卡 | 1×**B300×8** + 1×**MI325X×8**（fabric，带 RDMA） | **2×MI325X×8 + 1×MI350X×8**（fabric，K8S 1.37） |
| 共享存储 | NFS | DO Spaces + rclone | NFS（独立 droplet） |
| 重点 | 走通全链路：operator → CR → 集群 → 作业 | 多卡通信：NVLink/IF 域内 allReduce 780/297 GiB/s | **容器作业（pyxis + enroot）**：跨节点 GPU Direct RDMA 337 GiB/s |
| 文档 | `basic.md` | `medium.md`（英文版 `medium-en.md`） | `containerized-jobs/` 软件包（中英双语） |

## 文档地图

| 文档 | 内容 | 语言 |
|------|------|------|
| **`containerized-jobs/`** | 容器作业 POC 软件包（自含、可直接整体分享）：`containerized-jobs-concepts.md`（原理：pyxis/enroot 机制、命名空间继承、两层镜像模型、隔离）+ `containerized-jobs-poc.md`（完整实验记录：9 章，全部命令与实测结果）+ 全部部署 YAML、测试脚本与原始作业输出；两文档均有英文版 | 中文 + English |
| **`medium.md`** | medium 集群全程实录：集群 → Spaces+rclone 共享存储 → MariaDB 记账 → Slinky operator → 自建镜像 → CPU/GPU 两套 Slurm 集群 → 三轮 AllReduce 实测（含带宽对照与踩坑）；开头有[部署总览](medium.md#overview)，末尾有实测输出存档 | 中文 |
| `medium-en.md` | 同上的英文版（结构、锚点与中文版一一对应） | English |
| **`basic.md`** | basic 集群（H100/MI325X 单卡）实录：首次走通 values → CR → operator → pod → 动态注册 → 记账全链路，含伸缩与故障处理实验 | 中文 |
| **`concepts.md`** | 16 条基础概念：Operator/CRD、Helm 记账、cert-manager、存储（StorageClass/NFS/mountPropagation）、MariaDB（TLS/CRD）、两层调度器资源分工、Multus NAD 解析、伸缩与故障机制等——按部署的认知顺序分组 | 中文 |
| **`slurm-k8s.md`** | 集成方式与选型：模式 A（Slurm in K8S）vs 模式 B（slurm-bridge）等方案对照、业界实践、选型依据——容器作业（pyxis）已有实测（§3.6、§8） | 中文 |

## 目录结构

```
├── medium.md / medium-en.md / basic.md / concepts.md / slurm-k8s.md   # 文档
├── containerized-jobs/         # 容器作业 POC 软件包（自含）
│   ├── *.md                    #    concepts/poc 文档（中英双语）+ README
│   ├── access/ storage/ rdma/ mariadb/ test-pods/   # 部署 YAML（SSH key、NFS、NAD、MariaDB、测试 pod）
│   └── rx-pyxis/               #    Slinky values（pyxis NodeSet）+ 运行态存档 + 测试脚本与实测证据
├── medium/                    # medium 集群的全部 YAML 与存档
│   ├── images/                #    4 个 Dockerfile（cpu / login-cpu / b300 / mi325x）
│   ├── rx-slurm1/  rx-slurm2/ #    各集群 values + SSH overlay + 运行态存档（conf/pod/nodeset）
│   ├── rx-slurm1-test/  rx-slurm2-test/   # 测试代码、sbatch 脚本与原始输出
│   └── *.yaml                #    rclone-ds、mariadb、NAD×24、test-server 等
└── basic/                     # basic 集群的 YAML（NFS、mariadb、values 等）
```

## 关键结论速览

- **部署模式**：每套 Slurm 集群一个命名空间（release = clusterName = ns），共享一个 MariaDB 记账库（表按 clusterName 前缀隔离），共享存储统一挂 `/shared`。
- **资源分工**：GPU 节点"全量托管"（CPU/MEM 不设限，Slurm 看到整机 224/160 核；设备仍由 device plugin 交割）；CPU 集群"切片托管"（4 核/pod）。两模式对照见 `concepts.md` 第 12 条。
- **带宽阶梯**（同一 1 GiB allReduce）：CPU pod TCP 0.20 GiB/s → 不限核 0.64 GiB/s → **B300 NVLink 780 GiB/s / MI325X IF 297 GiB/s**。
- **RDMA 双层**：`rdma/fabric*` 资源（verbs 设备文件）+ Multus NAD 注解（网卡+ULA 地址）缺一不可；NAD 跨命名空间引用必须带 `default/` 前缀。
- **跨节点 GPU Direct RDMA（POC 已实测）**：两节点 16-GPU AllReduce busbw **337 GiB/s**（NCCL 日志定案 `NET/IB/0/GDRDMA`）；MI350X 单节点 8-GPU **367 GiB/s**。
- **容器作业（POC 已实测）**：`srun/sbatch --container-image` 用上游 `slurmd-pyxis` 镜像**开箱即用、零自建**；enroot 容器只换 rootfs——网络/IPC/设备视图全部继承 worker pod，GPU/RDMA verbs/fabric 网卡/NFS 全可见（仅 NFS 需 `--container-mounts`）。容器不是性能边界。
- **隔离与踩坑**：per-job GPU 隔离是 env 软隔离（`ROCR/CUDA_VISIBLE_DEVICES`），硬隔离须 `ConstrainDevices=yes`；MI350X（ionic NIC）训练镜像必须含 `libionic1`——漏装则 NCCL 静默回退 TCP；`SLURM_NODEID` 可与主机名反序——rendezvous 的 rank 要按排序列表推导。

## 阅读建议

- **想复现部署**：从 `medium.md` 的[部署总览](medium.md#overview)入手，按章顺序执行，命令可直接复制。
- **想看容器作业（pyxis + enroot）**：直接打开 `containerized-jobs/README.md`——软件包自含（双语文档 + 全部工件）。
- **想理解原理**：先读 `concepts.md` 的第 1 条（Operator），再按需查其他条目；实操文档中的概念都有交叉引用。
- **只想看结论**：上面"关键结论速览"+ 各文档开头的总览/目录。

---

*所有 IP、LB 地址、digest 都是部署时点的实测值（basic/medium：2026-11-21/22；containerized-jobs POC：2026-12-26/27），会随重建变化；文档中已标注查询命令。*
