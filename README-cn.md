<a id="top"></a>

# Slinky Lab：Slurm over Kubernetes 实操笔记

> 在 DigitalOcean Kubernetes（DOKS）上部署 [Slinky](https://github.com/SlinkyProject/slurm-operator)（Slurm on Kubernetes，模式 A）的完整实操记录：从创建集群到跑通 GPU 作业，所有结论都来自真实部署与实验，标注"推断""未实测"的内容是未经本集群验证的。

**两套集群，同一套方法：**

| | basic（nyc2） | medium（sfo2） |
|---|---|---|
| GPU | 1×H100 单卡 + 1×MI325X 单卡 | 1×**B300×8** + 1×**MI325X×8**（fabric，带 RDMA） |
| 共享存储 | NFS | DO Spaces + rclone |
| 重点 | 走通全链路：operator → CR → 集群 → 作业 | 多卡通信：NVLink/IF 域内 allReduce 780/297 GiB/s |
| 文档 | `basic.md` | `medium.md`（英文版 `medium-en.md`） |

## 文档地图

| 文档 | 内容 | 语言 |
|------|------|------|
| **`medium.md`** | medium 集群全程实录：集群 → Spaces+rclone 共享存储 → MariaDB 记账 → Slinky operator → 自建镜像 → CPU/GPU 两套 Slurm 集群 → 三轮 AllReduce 实测（含带宽对照与踩坑）；开头有[部署总览](medium.md#overview)，末尾有实测输出存档 | 中文 |
| `medium-en.md` | 同上的英文版（结构、锚点与中文版一一对应） | English |
| **`basic.md`** | basic 集群（H100/MI325X 单卡）实录：首次走通 values → CR → operator → pod → 动态注册 → 记账全链路，含伸缩与故障处理实验 | 中文 |
| **`concepts.md`** | 16 条基础概念：Operator/CRD、Helm 记账、cert-manager、存储（StorageClass/NFS/mountPropagation）、MariaDB（TLS/CRD）、两层调度器资源分工、Multus NAD 解析、伸缩与故障机制等——按部署的认知顺序分组 | 中文 |
| **`slurm-k8s.md`** | 集成方式与选型：模式 A（Slurm in K8S）vs 模式 B（slurm-bridge）等方案对照、业界实践、选型依据 | 中文 |

## 目录结构

```
├── medium.md / medium-en.md / basic.md / concepts.md / slurm-k8s.md   # 文档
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
- **带宽阶梯**（同一 1 GiB allReduce）：CPU pod TCP 0.20 GiB/s → 不限核 0.64 GiB/s → **B300 NVLink 780 GiB/s / MI325X IF 297 GiB/s**。跨节点 RDMA（NCCL/RCCL 走 fabric）是下一步。
- **RDMA 双层**：`rdma/fabric*` 资源（verbs 设备文件）+ Multus NAD 注解（网卡+ULA 地址）缺一不可；NAD 跨命名空间引用必须带 `default/` 前缀。

## 阅读建议

- **想复现部署**：从 `medium.md` 的[部署总览](medium.md#overview)入手，按章顺序执行，命令可直接复制。
- **想理解原理**：先读 `concepts.md` 的第 1 条（Operator），再按需查其他条目；实操文档中的概念都有交叉引用。
- **只想看结论**：上面"关键结论速览"+ 各文档开头的总览/目录。

---

*所有 IP、LB 地址、digest 都是部署时点（2026-11-21/22）的实测值，会随重建变化；文档中已标注查询命令。*
