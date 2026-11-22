<a id="top"></a>

# 基础概念

> 本文档记录部署过程中涉及的**概念**：它是什么、为什么需要、和什么相关。实操步骤、命令和结果在 `basic.md`（nyc2 集群）和 `medium.md`（sfo2 集群），集成方式与选型在 `slurm-k8s.md`。
>
> 每条概念按"一句话 → 背景 → 原理 → 范围 → 本集群的实测"组织；"推断""未实测""未验证"表示没有在本集群验证过。新增概念时在目录里加一行。
>
> 条目按**部署的认知顺序**分组排列：先讲 K8S 的基础机制（东西怎么装进集群），再讲存储、数据库，然后是 CRD 词汇表、Slurm 集群本体，最后是使用与运维。

## 目录

**K8S 基础机制**

1. [Operator、CRD 与控制循环](#operator)
2. [Helm 的 release 记账：账本是什么、记在哪](#helm-releases)
3. [cert-manager 与 webhook 证书](#cert-manager)

**存储**

4. [StorageClass 与 do-block-storage-retain](#storageclass)
5. [数据库为什么不放 NFS](#db-storage)
6. [mountPropagation：挂载在容器与宿主机之间怎么传播](#mount-propagation)

**数据库**

7. [MariaDB 的 TLS 与密码认证](#mariadb-tls)
8. [mariadb-operator 的 CRD 体系](#mariadb-crds)

**CRD 词汇表**

9. [cert-manager 与 slurm-operator 的 CRD](#certmanager-slinky-crds)

**Slurm on K8S 集群**

10. [Slinky 集群里各组件是什么、怎么连](#components)
11. [GPU 容器里的驱动和工具从哪来：NVIDIA 与 AMD 的差别](#gpu-userland)
12. [K8S 与 Slurm 两层调度器的资源分工：全量托管 vs 切片托管](#resources)
13. [Multus 注解怎么找到 NAD：命名空间解析规则](#multus-ns)

**使用与运维**

14. [使用 Slurm over K8S 的主要方式](#usage)
15. [Slurm 集群怎么伸缩：底层原理（手动与自动）](#scaling)
16. [Slurm over K8S 的故障检测与处理机制](#fault-handling)

---

<a id="operator"></a>

## 1. Operator、CRD 与控制循环

**一句话：** Operator 是跑在 K8S 里的一个程序，它把"运维某个复杂应用的经验"写成代码：你用一个自定义资源声明"我要什么"，它负责持续地把集群调整成这个样子。本方案里有两个：slurm-operator（管 Slurm）和 mariadb-operator（管 MariaDB）。

**三个组成部分：**

| 概念 | 是什么 | 例子 |
|------|--------|------|
| CRD（自定义资源定义） | 给 K8S API 增加一种新的资源类型 | `NodeSet`、`MariaDB` 本来 K8S 不认识，装了 CRD 才认识 |
| CR（自定义资源） | 这种类型的一个具体对象，是你写的"期望状态" | `basic/mariadb.yaml` 就是一个 `MariaDB` 的 CR |
| 控制器（operator 本体） | 一个 pod，监听 CR 的变化，创建和维护底层资源 | `mariadb-operator` 的 pod |

所以"装一个 operator"通常是两步：先装 CRD，再装 operator 本体。mariadb-operator 的 chart 拆成 `mariadb-operator-crds` 和 `mariadb-operator` 两个；slurm-operator 用 `crds.enabled=true` 把 CRD 作为子 chart 一起装。

**控制循环（reconcile）：** 你 `kubectl apply` 一个 CR（期望状态）→ operator 监听到变化 → 对比期望与实际 → 不一致就创建或修改底层资源（StatefulSet、Service、Secret、PVC……）→ 资源变化或 pod 故障会再次触发，回到对比。关键是**持续**：pod 被删了 operator 会重建；改了 CR 它会把底层资源改成新样子。

**本集群里的实例（实测）：** 我们只写了 1 个 `MariaDB`（`slurm/mariadb`），mariadb-operator 据此创建了 StatefulSet `mariadb`（ownerReference 指向 `MariaDB/mariadb`）、pod `mariadb-0`、PVC `storage-mariadb-0`、2 个 Service、7 个 Secret，以及 `Database`/`User`/`Grant` 子资源；集群里因此多了 12 种 `k8s.mariadb.com` 的 CRD。

**slurm-operator 管什么**（已部署：6 个 CRD，除下表 5 个外还有 `Token`；webhook 同时有 Validating 和 Mutating）：

| CR 类型 | 对应的 Slurm 组件 |
|---------|-------------------|
| `Controller` | slurmctld |
| `NodeSet` | slurmd 计算节点（每个 pod 一个 Slurm 节点） |
| `LoginSet` | 登录节点 |
| `RestApi` | slurmrestd |
| `Accounting` | slurmdbd |

`slurm` 这个 Helm chart 做的事是根据 values 渲染出这些 CR，真正创建 pod 和 Service 的是 operator。它还会**读取 Slurm 自身的状态**（通过 REST API）并据此决策：把 Slurm 节点状态写回 pod 的 condition，缩容或升级前先 drain，slurmd 以动态节点注册所以 pod 增减不用改 `slurm.conf`。

**operator 与 Helm 的区别：** Helm 把模板渲染成一批资源并安装、升级、卸载，装完就不管了，资源被删不会自动恢复，也不懂应用；operator 持续运行并维护应用状态，懂应用的运维逻辑（先 drain 再缩容、故障恢复、备份）。两者常一起用：Helm 装 operator 并渲染 CR，operator 管应用。

**实用提示：** 查 CR：`kubectl get mariadb -n slurm`；某个 operator 提供的全部类型：`kubectl api-resources --api-group=k8s.mariadb.com`；字段说明：`kubectl explain mariadb.spec`（本方案就是这样发现 `image` 必填的）。删除顺序：先删 CR，再卸载 operator，最后才卸载 CRD（卸载 CRD 会删除该类型的所有 CR）。改配置要改 CR 或 Helm values，不要手工改 operator 生成的底层资源，会被覆盖回去。operator 不可用时，已运行的 pod 通常继续运行，但 CR 的变化不会被处理，故障也不会被自动修复。

[↑ 回到目录](#top)

---

<a id="helm-releases"></a>

## 2. Helm 的 release 记账：账本是什么、记在哪

**一句话：** Helm 每次安装/升级都把**那一次渲染出的全部资源的完整快照**写进一个普通 Secret（`sh.helm.release.v1.<release>.v<版本>`）——这是 Helm 单方面的私账，K8S 和其他工具都不知道它存在，只有 Helm 自己消费。

**背景：** `helm upgrade`/`rollback`/`uninstall` 需要知道"上次装了什么、第几版、渲染出的完整资源清单"，才能实现升级、按账本逐项删除、回滚。`kubectl apply` 直装的资源没有这份账，代价是失去 `helm upgrade/rollback`——记账换来可管理性。

**原理：**

- **记的是完整快照，不是增量：** 每次 `install`/`upgrade` 写一个**新的** Secret——`v1`、`v2`、`v3`……每个装着那一次的完整资源清单拷贝。"两版之间改了什么"靠比对相邻快照推算；回滚 = 拿旧快照照着重建（不需要反向操作）。
- **版本序列 = 一串 `v<N>` Secret：** `helm list` 列账本、`helm history` 列单个 release 的版本序列；历史会积累，`--max` 可限制保留版数。
- **账本的 ns 与资源的 ns 是两个不相干的维度：** 资源作用域由种类决定（CR 属 ns、CRD 全集群），账本位置由安装时的 `--namespace` 决定（Helm 3 规则：账本跟 release 的 ns）。后果在卸载——`helm uninstall` 按账本位置定位 release，不带 `-n` 时用当前上下文的 ns，账本不在就报 not found。

**范围：** 对纯 CRD 的 release（如 mariadb-operator-crds），`--namespace` 对 CRD 本身毫无影响（集群级、无 ns 属性），只决定账本住哪。

**本集群的实测：** medium 集群 6 个 release 各一本账（`helm list -A`），rx-slurm2 经两轮修坑 upgrade 到 REVISION 3——原始输出见 medium.md 附录 A.7；记账放哪的取舍见 medium.md 3.1（mariadb 两个 release 的账本同 ns）。

[↑ 回到目录](#top)

---

<a id="cert-manager"></a>

## 3. cert-manager 与 webhook 证书

**一句话：** cert-manager 在这里只做一件事：给 slurm-operator 的 admission webhook 签发并自动续期 HTTPS 证书。它不是集群内部通信的通用加密，也与 Slurm 自己的认证无关。

**背景：** K8S 的 *admission webhook* 是一种扩展机制：创建或修改某类资源时，API server 先把请求转发给一个外部服务，由它校验或修改后再放行。slurm-operator 用它检查自己的资源（`Controller`、`NodeSet`、`LoginSet`、`RestApi`、`Accounting` 等），例如拒绝配置不合法的 NodeSet。API server 调用 webhook 必须走 HTTPS 并信任它的证书，这就需要：一张给 webhook Service 的服务端证书、签发它的 CA（写进 webhook 配置的 `caBundle`）、到期前自动更换。cert-manager 自动完成这三件事。

```
kubectl / helm ── 创建或修改 NodeSet 等 ──▶ API server ──HTTPS（用 caBundle 验证）──▶ slurm-operator-webhook
                                                              ◀── 允许 / 拒绝 / 修改后允许 ──┘
```

只有 **API server 到 webhook** 这一跳用到这张证书。

**cert-manager 的对象：** `Issuer`（谁来签发）、`Certificate`（需要什么证书：域名、有效期、存放的 Secret）、`Secret`（证书和私钥，webhook pod 挂载）、cainjector（靠注解 `cert-manager.io/inject-ca-from` 把 CA 自动填进 webhook 配置的 `caBundle`）、controller（到 `renewBefore` 时自动续期）。

**slurm-operator chart 1.2.4 实际创建的链路**（已核对模板，并在集群里看到了这些对象）：

```
自签名 Issuer slurm-operator-webhook-self-issuer
   └─签发─▶ CA Certificate slurm-operator-webhook-root-ca（isCA）
                └─ CA Issuer slurm-operator-webhook-root-issuer
                        └─签发─▶ 服务端 Certificate slurm-operator-webhook-ca（Secret 同名）
                                   域名：<webhook 名>、<webhook 名>.<命名空间>.svc
```

两张证书有效期默认 5 年（`43800h`），到期前 1 年（`8760h`）续期，可由 `certManager.duration`、`certManager.renewBefore` 调整；这些对象都在 operator 所在的命名空间（`slinky`），实测 READY=True。webhook 配置带 `cert-manager.io/inject-ca-from` 注解，`caBundle` 由 cainjector 填入。

**它不负责什么：**

| 容易混淆的通信 | 实际机制 |
|----------------|----------|
| slurmctld、slurmd、login 之间的认证 | Slurm 自己的 `auth/slurm`（`slurm.key`）和 `auth/jwt`（`jwt.key`），chart 生成 Secret `slurm-auth-slurm`、`slurm-auth-jwt` |
| pod 之间的网络通信 | 走 CNI（本集群 Cilium），不由 cert-manager 加密 |
| 用户访问 | `kubectl exec` 进 login pod，不经过 webhook |
| operator 调用 Slurm REST API | 用 JWT，与这张证书无关 |

**需要额外配置认证、DNS 吗？不需要。** 这里是自签名，全部在集群内完成，不连接外部服务；webhook 证书的域名是集群内的 Service 名（由 CoreDNS 解析），不需要公网域名；安装命令只有 `--set crds.enabled=true` 一个参数。认证和 DNS 配置是签发**公网证书**才要做的：用 Let's Encrypt 等 ACME 服务（要 ACME 账号，HTTP-01 或 DNS-01 验证，DNS-01 还要 DNS 服务商的 API 凭据）、对接企业 CA 或 Vault（要连接信息和凭据）、给 Ingress 或对外域名加 HTTPS（要域名和对应的 Issuer）。本方案都没有，登录节点只用 `ClusterIP`。

**什么时候用、能不装吗：** 必须在安装 slurm-operator **之前**装好 cert-manager 并等 pod 就绪（`basic.md` 4.4 步骤 2 和 4）；之后它一直在后台，只负责续期，不参与作业调度。没有它，operator 的安装会失败（chart 里的 `Issuer`、`Certificate` 找不到 CRD，推断，未实测）。也可以不装：安装 operator 时加 `--set certManager.enabled=false`，chart 会在渲染时用 Helm 的 `genCA` / `genSignedCert` 生成自签名 CA 和证书并写入 `caBundle`（上游文档的备选方式），代价是没有 cert-manager 的自动续期。本方案选用 cert-manager，因为这是上游缺省做法。

**检查命令：**

``` bash
kubectl -n cert-manager get pods
kubectl -n slinky get issuer,certificate                     # 2 个 Issuer、2 个 Certificate，READY=True
kubectl get validatingwebhookconfigurations,mutatingwebhookconfigurations | grep slurm
```

[↑ 回到目录](#top)

---

<a id="storageclass"></a>

## 4. StorageClass 与 do-block-storage-retain

**一句话：** `do-block-storage-retain` 是 DOKS 自带的一个 StorageClass，背后是 DigitalOcean 块存储卷，特点是**删除 PVC 后卷和数据仍然保留**。

**StorageClass 是什么：** 描述"怎么动态创建存储卷"（用哪个供给器、卷的参数、删除时怎么处理）。PVC 里的 `storageClassName`：省略 = 使用集群缺省类（本集群是 `do-block-storage`）；写 `""` = 不使用任何类，不动态创建，只能绑定手工创建的静态 PV（第 2 章的 NFS 就是这样）；写具体名字 = 使用那个类。

**本集群的块存储类**（参数都是在集群里查到的）：

| StorageClass | 回收策略 | 文件系统 | 缺省 |
|--------------|----------|----------|------|
| `do-block-storage` | Delete | ext4 | 是 |
| `do-block-storage-retain` | **Retain** | ext4 | 否 |
| `do-block-storage-xfs` | Delete | xfs | 否 |
| `do-block-storage-xfs-retain` | Retain | xfs | 否 |

四个类共同的参数：供给器 `dobs.csi.digitalocean.com`（DO 块存储 CSI），绑定模式 `Immediate`（创建 PVC 后立即创建卷），允许扩容。

**回收策略：** Delete 时，删除 PVC 后 PV 和 DO 上的块存储卷一起被删，数据丢失，清理自动；Retain 时，PV 变为 `Released`，DO 上的卷和数据保留，清理要**手动**（删 PV，再在 DO 上删卷）。Retain 适合数据库这类不能因误删 PVC 而丢失的数据。

**块存储卷的特点：** RWO，同一时刻只能挂到一个节点；属于某个区域（本集群 MariaDB 的 PV 带 `region=nyc2` 的节点亲和）；可以扩容，不能缩小。

**卷是怎么挂到节点上的：** 块存储卷不是挂在 pod 上，而是先挂到**运行该 pod 的节点**（一台虚拟机）上，再由 kubelet 挂进 pod。流程：pod 被调度到某节点 → DO 的 CSI 驱动在 K8S 里创建 `VolumeAttachment`，并通过 DO API 把卷挂到该节点对应的 Droplet → kubelet 格式化（首次）并挂载进 pod → pod 迁移到别的节点时，卷先卸下再挂到新节点，期间服务短暂不可用。

实测（2026-11-19）：`mariadb-0` 在节点 `rs-cpu-pool-3a0dwd`，`VolumeAttachment` 把该 PV 挂在这个节点上（`attached=true`），DO 侧卷挂在 Droplet `620875204`，与该节点的 providerID `digitalocean://620875204` 一致。

``` bash
kubectl get volumeattachment -o custom-columns=NAME:.metadata.name,NODE:.spec.nodeName,PV:.spec.source.persistentVolumeName,ATTACHED:.status.attached
kubectl get nodes -o custom-columns=NAME:.metadata.name,PROVIDER:.spec.providerID       # 节点与 DO Droplet ID 的对应
doctl compute volume get <卷 ID> --format Name,Size,Region,DropletIDs                    # DO 侧：卷挂在哪个 Droplet
```

**PVC 是怎么产生的：** 两种来源：手写 PVC（如 `do-nfs-pvc`，`basic/nfs-pvc.yaml`）；StatefulSet 的 `volumeClaimTemplates` 按模板为每个副本自动创建，名字 `<模板名>-<pod 名>`（如 `storage-mariadb-0`、`statesave-slurm-controller-0`）。`storage-mariadb-0` 的链条：`basic/mariadb.yaml` 的 `spec.storage` → mariadb-operator 写进 StatefulSet 的 `volumeClaimTemplates` → StatefulSet 创建 PVC → CSI 驱动按存储类创建 PV 和块存储卷；副本增加时依次出现 `-1`、`-2`。这类 PVC **没有 ownerReference**（已核对），删除 StatefulSet 时 K8S 不会级联删除它，数据不容易被误删，代价是清理要手动。

**本方案中的使用：**

| 用途 | StorageClass | 原因 |
|------|--------------|------|
| MariaDB 数据目录（`storage-mariadb-0`，10Gi，挂在 `/var/lib/mysql`） | `do-block-storage-retain` | 记账数据不能因为删除 PVC 而丢失 |
| slurmctld 状态目录（`statesave-slurm-controller-0`，4Gi） | `do-block-storage`（缺省） | chart 缺省，状态可重建 |
| `/shared`（NFS，100Gi） | 无（`""`，静态 PV，Retain） | 需要多节点同时读写（RWX），块存储做不到 |

清理 Retain 卷时，账号下可能有很多其他区域、其他集群的卷（`doctl compute volume list`），要用卷名里的 PVC 编号（如 `pvc-bcbc1c75-...`）核对，不要误删；块存储的容量上下限请以 DigitalOcean 官方文档为准，本文未核实。

[↑ 回到目录](#top)

---

<a id="db-storage"></a>

## 5. 数据库为什么不放 NFS

**一句话：** 数据库（这里是 Slurm 记账用的 MariaDB）的数据目录应放在块存储上；NFS 技术上能挂，但不推荐。

**为什么不推荐（MariaDB/MySQL 的通用经验，不是针对 Slinky 的结论）：**

- **性能和延迟：** 数据库对小块随机读写和 `fsync` 敏感，NFS 的网络往返会明显拖慢事务提交。
- **一致性与锁：** InnoDB 依赖文件锁和可靠的 `fsync` 语义，NFS 在服务端或网络异常时更容易出问题，轻则报错，重则数据损坏。
- **故障表现：** 本集群的 NFS 挂载用了 `hard` 选项，NFS 不可用时数据库进程会卡死在 I/O 上，而不是报错退出。

**在本集群上的两个具体障碍：** ① root 写入 NFS 的文件属主会显示为 `nobody`（疑为 root squash，未验证服务端配置），MariaDB 启动时要把数据目录改成自己的用户并初始化，很可能失败；② `do-nfs-pv` 是静态 PV，只能被一个 PVC 绑定（已绑给 `do-nfs-pvc`），而 mariadb-operator 靠 StorageClass 动态创建 PVC，用不上它。

**本方案的存储分工：**

| 存储 | 用途 |
|------|------|
| NFS（`do-nfs-pvc`，RWX） | `/shared`：脚本、数据、作业输出，多个 pod 同时读写 |
| `do-block-storage-retain`（RWO） | MariaDB 数据目录：只被一个 pod 使用，要低延迟和可靠的 `fsync` |
| `do-block-storage`（缺省，RWO） | slurmctld 的状态目录（4Gi） |

选 `-retain` 而不是缺省类，是因为缺省类回收策略为 `Delete`，删除 PVC 时数据一起被删；`-retain` 保留卷，代价是清理时要手动删卷。

[↑ 回到目录](#top)

---

<a id="mount-propagation"></a>

## 6. mountPropagation：挂载在容器与宿主机之间怎么传播

**一句话：** `mountPropagation` 决定挂载事件在容器和宿主机之间互相"看得见"的范围——想让**容器里做的挂载传出去给大家用**，必须 `Bidirectional`（且要求特权容器）；只想消费别人的挂载，`HostToContainer` 就够。

**背景：** Linux 给每个 pod 容器独立的 mount namespace。容器里 `mount` 起来的东西，宿主机和别的 pod 默认不知道；反过来宿主机的挂载，容器也未必继承。K8S 的 hostPath/卷挂载用 `mountPropagation` 字段显式控制这个边界。

**原理（三种取值）：**

| 取值 | 容器里的挂载 → 宿主机可见 | 宿主机的挂载 → 容器可见 |
|------|--------------------------|------------------------|
| `None`（缺省） | ❌ | ❌ |
| `HostToContainer` | ❌ | ✅（单向：继承宿主机挂载树上的一切，含别的 pod 传播出来的） |
| `Bidirectional` | ✅ | ✅（双向） |

两个关键约束/后果：

- **`Bidirectional` 要求特权容器**（K8S 的安全约束——否则任何 pod 都能把挂载悄悄塞回宿主机的挂载树）。
- **挂载的生死绑定在做挂载的那个 pod 上：** 做挂载的容器一死，挂载消失，宿主机和其他 pod 侧立即看到空目录；它重启后挂载回来，中间有不可用窗口。

**典型分工：** "提供者"pod（fuse/NFS 挂载的 DaemonSet）用 `Bidirectional` 把挂载传出去；"消费者"pod（挂同一路径的工作负载）用 `HostToContainer`——自己不做挂载，只要看得见。

**本集群的实测：** medium 集群的共享存储（medium.md 2.2）——rclone-ds pod 里做 fuse 挂载（`/mnt/ds`），配 `Bidirectional` 才让宿主机和 Slurm worker 看到 Spaces 内容（配 `HostToContainer` 则外面只是空目录）；login/worker 消费端用 `HostToContainer`，跨节点写读实测互通。basic 集群的 NFS 没这个问题，因为 NFS 挂在宿主机上、pod 只做消费。

[↑ 回到目录](#top)

---

<a id="mariadb-tls"></a>

## 7. MariaDB 的 TLS 与密码认证

**一句话：** 集群内访问 MariaDB 是**密码认证（必须）加 TLS（可用但不强制）**。operator 启用了 TLS 并创建了证书，客户端缺省会用 TLS，但服务端不拒绝不加密的连接；密码和权限则严格检查。

**实测（2026-11-19，`basic/mariadb-tls-test.yaml` 的临时客户端 pod，经 Service `mariadb`）：**

| # | 连接方式 | 结果 | 说明 |
|---|----------|------|------|
| 1 | 默认客户端选项，正确密码 | 成功，`TLSv1.3`、`TLS_AES_256_GCM_SHA384` | MariaDB 11.8 客户端缺省就用 TLS |
| 2 | `--skip-ssl`，正确密码 | **成功**，`Ssl_version` 为空 | 服务端不强制 TLS（`require_secure_transport=0`） |
| 3 | 要求 TLS 并用 CA 校验服务端证书，正确密码 | 成功 | 证书链和域名 `mariadb` 都通过 |
| 4 | TLS 校验通过，错误密码 | `ERROR 1045 Access denied` | 密码必须 |
| 5 | TLS 校验通过，不带密码 | `ERROR 1045 Access denied` | 不能匿名登录 |
| 6 | TLS 校验通过，正确密码，访问 `mysql` 库 | `ERROR 1044 Access denied` | `slurm` 用户只能访问 `slurm_acct_db` |

另一次不带 `--ssl-ca` 且不带密码的测试在 TLS 阶段就失败（`self-signed certificate in certificate chain`）：缺省客户端不带密码时会校验服务端证书，而证书是自签名的，这是客户端行为，不是服务端拒绝。

服务端配置（已核对）：`spec.tls.enabled: true`，`tls_version = TLSv1.3`，`require_secure_transport = 0`；`slurm` 和 `root` 的 `ssl_type` 为空（没有 `REQUIRE SSL`），认证插件 `mysql_native_password`。

**证书：** CA `mariadb-ca` 有效期 3 年（到 2029-11-18）；服务端证书 `mariadb-server-cert` 约 90 天，**到 2027-02-17**，SAN 包含 `mariadb`、`mariadb.slurm`、`mariadb.slurm.svc`、`*.mariadb-internal...`、`localhost` 等，所以集群内用 Service 名连接都能通过校验；客户端证书 `mariadb-client-cert`（CN `mariadb-client`，用途未核实）。operator 应当会自动续期，但本集群未验证，到期前要检查。

**slurmdbd 有没有用 TLS：未验证。** 只有 `mariadb-0` 挂载了这些证书；slurmdbd 没有挂 CA，`slurmdbd.conf` 里也没有 TLS 参数（只有 `StorageType`、`StorageHost`、`StoragePort`、`StorageUser`、`StorageLoc`）。服务端两种连接都接受，所以它能连上（记账已验证可用）；`performance_schema` 是关闭的，服务端看不到每个连接是否加密。slurmdbd 没有 CA，即使用了 TLS 也不会校验服务端证书（推断）。验证办法：重启 `slurm-accounting-0`，比较数据库 `Ssl_accepts`（TLS 握手数）和 `Connections` 的差值变化（会短暂中断记账，没有实测）。

**想强制 TLS（未实施，未测试）：** 服务端把 `require_secure_transport=ON` 加进 `myCnf` 或对用户设 `REQUIRE SSL`（`myCnf` 改动会重启数据库，且 operator 自己的 TLS 配置文件把它设成 `false`，两处谁生效没有验证）；客户端要给 slurmdbd 挂 CA 并通过 `StorageParameters` 传 TLS 参数（写法没有查）。只开服务端会让 slurmdbd 连不上。

[↑ 回到目录](#top)

---

<a id="mariadb-crds"></a>

## 8. mariadb-operator 的 CRD 体系

**一句话：** mariadb-operator 用 12 个 CRD 把 MariaDB 的完整运维词汇表——实例、库、用户、权限、备份、恢复、代理——全部声明化；需要哪个能力就写哪个 CR，不用学新工具。

**背景：** 传统数据库运维靠手工命令（`mysqldump` 建备份、`GRANT` 建权限），操作分散、不可复现。operator 模式把这些动作变成 K8S 资源：**CR 里的"期望状态"由 operator 负责变成现实**（第 1 条的通用原理），数据库领域尤其受益——备份这类容易忘的操作可以声明成带调度的 CR，一直"存在"在集群里。

**12 个 CRD 按用途分四组（短名括注）：**

| 组 | CRD | 作用 |
|----|-----|------|
| 实例类 | `mariadbs`（mdb） | **数据库实例本体**（副本、镜像、存储、myCnf、TLS 一份声明）；`externalmariadbs`（emdb）声明集群外的 MariaDB；`maxscales`（mxs）是官方代理（读写分离/故障转移） |
| 数据类 | `databases`（dmdb）、`users`（umdb）、`grants`（gmdb）、`sqljobs`（smdb） | 建库、建用户、授权；`sqljobs` 跑一次性 SQL（初始化 schema） |
| 备份恢复类 | `backups`（bmdb）、`restores`（rmdb）、`physicalbackups`（pbmdb）、`pointintimerecoveries`（pitr） | 逻辑备份（可定时）、恢复、物理备份（库大时快）、时间点恢复（binlog 回放） |
| 接入类 | `connections`（cmdb） | 集中声明连接参数/凭据，供备份、SqlJob 引用，避免到处写密码 |

**范围：** CRD 是"能力菜单"，不是"必须全点"——只用 `mariadbs` 时 operator 只派生用到的子资源；备份类没写 CR 就是没有备份（medium.md 3.4 的"无备份"注意事项就是这个含义，将来要备份写一份 `Backup` CR 即可）。

**本集群的实测：** basic（nyc2）和 medium（sfo2）集群都只手写 `mariadbs` 一份 CR，operator 派生出 `Database`（slurm_acct_db）、`User`（slurm）、`Grant` 各一，外加内置账号；备份四件套、maxscales、sqljobs、connections、externalmariadbs 均未使用。查看命令：`kubectl api-resources --api-group=k8s.mariadb.com`（12 个类型带短名/作用域），实例见 medium.md 3.4 的盘点命令。

[↑ 回到目录](#top)

---

<a id="certmanager-slinky-crds"></a>

## 9. cert-manager 与 slurm-operator 的 CRD

**一句话：** Slinky 的管理面由两组 CRD 构成——cert-manager 的 6 个管"证书怎么签发续期"，slurm-operator 的 6 个管"Slurm 集群怎么描述"；第 3 条讲过它们协作的链路，本条补齐 CRD 的完整词汇表。

**cert-manager 的 6 个（`*.cert-manager.io`，装于第 4 章）：**

| CRD | 作用 | 本集群使用 |
|-----|------|-----------|
| `Certificate` | 声明"要一张什么证书"（域名、有效期、存进哪个 Secret） | ✅ operator webhook 的 2 张（`slurm-operator-webhook-ca`、`-root-ca`） |
| `Issuer` | 谁来签发（CA 配置；ns 级） | ✅ 2 个（self、root） |
| `ClusterIssuer` | 同上但全集群级 | 未用（本集群自签名链路用 ns 级足够） |
| `CertificateRequest` | Certificate 的中间产物——向 Issuer 提交的 CSR，签发器处理后签出证书 | 自动产生 |
| `Order` / `Challenge` | ACME（Let's Encrypt 等）的订单与验证过程（HTTP-01/DNS-01） | 未用（自签名不经过 ACME） |

**slurm-operator 的 6 个（`*.slinky.slurm.net`，装于第 4 章）：**

| CRD | 描述的 Slurm 组件 | 本集群使用（第 5 章） |
|-----|------------------|----------------------|
| `Controller` | slurmctld（调度器） | ✅ 每集群 1 份 |
| `NodeSet` | 一组同构 slurmd 计算节点（**带 scale 子资源**，可被 `kubectl scale`/HPA 控制副本数） | ✅ b300、cpu、mi325 各 1 份 |
| `LoginSet` | 登录节点 | ✅ 1 份 |
| `RestApi` | slurmrestd（operator 经它读写 Slurm 状态） | ✅ 1 份 |
| `Accounting` | slurmdbd（记账，连 MariaDB） | ✅ 1 份 |
| `Token` | 访问令牌（内部管理用） | operator 自用 |

**两个体系的分工：** cert-manager 的 CRD 是**通用的证书词汇**（任何需要证书的组件都能用，第 3 条的链路只是它的一种消费方式）；slurm-operator 的 CRD 是**这一家 Slurm 的专用词汇**（helm 渲染出 CR、operator 读 CR 造 pod，第 15 条动态节点的入口）。共同点：都是"写 CR 声明期望、operator 负责实现"（第 1 条）。

**本集群的实测：** 第 4 章安装后 `kubectl get crd | grep -E "slinky|cert-manager"` 各 6 个；webhook 证书链上 Certificate/Issuer 全 READY=True（medium.md 4.2）。

[↑ 回到目录](#top)

---

<a id="components"></a>

## 10. Slinky 集群里各组件是什么、怎么连

**一句话：** 一套 Slinky 的 Slurm 集群由三类东西组成：管理组件（cert-manager、slurm-operator、webhook）、Slurm 组件（slurmctld、slurmdbd、slurmrestd、login、slurmd）和各 pod 里的辅助容器。operator 根据 CR 创建 Slurm 组件；Slurm 组件之间用 Slurm 自己的协议通信。以下 pod 名、端口、进程均为 2026-11-19 在集群里实测。

**管理组件（不属于 Slurm 本身）：**

| 组件 | 位置 | 作用 |
|------|------|------|
| cert-manager | 命名空间 `cert-manager`，3 个 pod | 为 operator 的 webhook 签发并续期 HTTPS 证书（第 3 条） |
| slurm-operator | 命名空间 `slinky` | 监听 `Controller`、`NodeSet`、`LoginSet`、`RestApi`、`Accounting` 等 CR，创建和维护下面的 pod；读取 Slurm 状态，在缩容前 drain 节点、把节点状态写回 pod（第 1 条） |
| slurm-operator-webhook | 命名空间 `slinky` | 创建或修改上述 CR 时由 API server 调用，做校验和修改（Validating 和 Mutating 两种 webhook） |

**Slurm 组件（命名空间 `slurm`）：**

| 组件 | pod 和端口 | 作用 |
|------|-----------|------|
| slurmctld | `slurm-controller-0`（StatefulSet），6817 | 中心调度器：接收作业、决定放到哪个节点、跟踪节点状态；通过 configless 把配置发给 slurmd 和登录节点。进程有 `slurmctld` 和 `slurmscriptd`（执行 prolog/epilog 等脚本） |
| slurmdbd | `slurm-accounting-0`，6819 | 记账：接收 slurmctld 的作业记录写入 MariaDB（`StorageHost=mariadb`、库 `slurm_acct_db`）；`sacct`、`sacctmgr`、`sreport` 通过它查询。pod 名叫 accounting，不叫 slurmdbd |
| slurmrestd | `slurm-restapi-*`（Deployment），6820 | REST API；operator 通过它读写 Slurm 状态，用 JWT 认证（Secret `slurm-auth-jwt`） |
| login | `slurm-login-slinky-*`（Deployment），22 | 用户入口，不运行作业。supervisord 管理三个进程：`sackd`（`--conf-server slurm-controller.slurm:6817`，拉取配置，使 `sinfo`、`srun`、`sbatch` 等客户端命令可用）、`sshd`、`sssd`（用户身份）。挂载 `/shared` |
| slurmd | `slurm-worker-<NodeSet 名>-<序号>`（NodeSet，StatefulSet 模式），6818 | 计算节点：向 slurmctld 注册为动态节点，接收并执行作业。特权容器，独占 1 张 GPU，容器里也有 sshd（supervisord 管理），挂载 `/shared` |

**辅助容器：**

| 容器 | 所在 pod | 作用 |
|------|----------|------|
| logfile | controller 和 slurmd 的 pod（`restartPolicy: Always` 的 init 容器，即 sidecar），alpine | 创建命名管道（如 `/var/log/slurm/slurmd.log`）并持续读取，使日志文件内容出现在 `kubectl logs` 里 |
| initconf | login pod（一次性 init 容器），alpine | 启动前把 Slurm 配置和密钥文件复制到共享空目录，属主改为 uid/gid 401（slurm 用户），设权限（密钥和 `slurmdbd.conf` 为 600，其余配置 644）；脚本注释说明是为了绕过临时卷不支持 securityContext 的限制 |
| reconfigure | **当前不存在** | values 里声明了它，但只有 `controller.inplaceReconfigure=true` 才会创建，用来在配置变化时执行 `scontrol reconfigure` 而不重建 pod；缺省 false，配置变化时 controller pod 会被重建（上游 README）。所以 controller pod 的 2/2 是 slurmctld + logfile |

**组件之间怎么连：**

```
用户 ── kubectl exec / ssh ──▶ login（sackd、sshd、sssd）
                                  │ 提交作业、查询状态（6817）
                                  ▼
                            slurmctld ── 记账记录（6819）──▶ slurmdbd ──▶ MariaDB（3306）
                              ▲    │
        注册、拉取配置（6817） │    │ 派发作业（6818）
                              │    ▼
                        slurmd（h100-0、mi325-0）── 读写 ──▶ /shared（NFS）

slurm-operator ── REST + JWT（6820）──▶ slurmrestd ──▶ slurmctld
```

**slurmctld 的状态目录（PVC `statesave-slurm-controller-0`）：**

| 项目 | 内容 |
|------|------|
| 作用 | slurmctld 定期把调度状态写到 `StateSaveLocation`，这个 PVC 挂在该目录。pod 重建或迁移后，slurmctld 从这里读回状态，作业队列、节点和分区状态等不会丢 |
| 路径 | `/var/spool/slurmctld/slurm_slurm`（`scontrol show config` 的 `StateSaveLocation`），属主 `slurm`（uid 401） |
| 内容（实测） | `job_state`、`node_state`、`part_state`、`assoc_mgr_state`、`assoc_usage`、`qos_usage`、`resv_state`、`trigger_state`、`last_tres`、`clustername`，以及 `hash.1/` 目录（Slurm 用它保存作业相关的文件）；多数文件有 `.old` 备份；文件时间显示大约每 5 分钟更新一次 |
| 大小 | 4Gi（可用 3.9G），已用约 124K |
| 来源 | 不是手写的 YAML：chart 的 `controller.persistence.enabled` 缺省 `true`，operator 在 StatefulSet `slurm-controller` 里生成 `volumeClaimTemplates`（模板名 `statesave`），由 StatefulSet 创建 PVC，机制与 `storage-mariadb-0` 相同（第 4 条）；存储类是缺省的 `do-block-storage`，RWO，回收策略 **Delete**；PVC 没有 ownerReference |
| 与另两类存储的区别 | 它存**调度状态**；**历史记账数据**在 MariaDB；用户的**脚本和数据**在 `/shared`（NFS） |

不要关掉它：上游文档说明，关闭持久化（`controller.persistence.enabled=false`）后，集群状态会在 controller pod 重启时丢失，还可能影响运行中的作业。回收策略是 Delete，删 PVC 时状态一起丢；`helm uninstall` 之后 PVC 可能保留，需要时手动删；重装时保留旧 PVC，新 controller 可能读到旧状态（推断，未实测）。想换存储类用 `controller.persistence.storageClassName`；高可用（`controller.ha.enabled`）需要 RWX 的 PVC（上游 README），本方案未启用。

``` bash
kubectl -n slurm get pvc statesave-slurm-controller-0
kubectl -n slurm exec slurm-controller-0 -c slurmctld -- scontrol show config | grep StateSaveLocation
kubectl -n slurm exec slurm-controller-0 -c slurmctld -- ls -la /var/spool/slurmctld/slurm_slurm
```

[↑ 回到目录](#top)

---

<a id="gpu-userland"></a>

## 11. GPU 容器里的驱动和工具从哪来：NVIDIA 与 AMD 的差别

**一句话：** 在本集群里，NVIDIA 的驱动用户态库和 `nvidia-smi` 由节点上的 NVIDIA 容器工具包在启动容器时**注入**；AMD 节点上**没有 ROCm 用户态软件，也没有对应的注入机制**，容器只拿到设备文件，ROCm 工具要自己带。这不是 Slinky 的限制，而是两家软件栈的设计差异加上这批节点的预装情况。

**容器用 GPU 需要三样东西：** ① 内核驱动（NVIDIA 的 `nvidia`、AMD 的 `amdgpu`），只能在宿主机；② 设备文件（NVIDIA：`/dev/nvidia0`、`nvidiactl` 等；AMD：`/dev/kfd`、`/dev/dri/*`），由 K8S device plugin 交给容器；③ 用户态软件（NVIDIA：`libcuda`、`libnvidia-ml`、`nvidia-smi`；AMD：ROCm 的 HSA 运行时、`rocm-smi`），取决于厂商设计。

**实测（2026-11-19）：**

| | NVIDIA H100 节点 | AMD MI325X 节点 |
|---|------------------|------------------|
| 宿主机上的用户态软件 | 有：`nvidia-smi`、`nvidia-persistenced`、`libcuda.so.1`、`libnvidia-ml.so.1`（驱动 580.196.07） | **没有**：找不到任何 `rocm*` 工具，ROCm/HSA 库数量为 0 |
| 宿主机上的容器工具包 | 有：`nvidia-container-toolkit`、`-runtime`、`-runtime-hook`、`nvidia-container-cli` | **没找到** `amd-ctk` |
| 内核驱动 | 有 | 有（`amdgpu`，版本文件 `6.19.14.31400000`） |
| device plugin | NVIDIA 插件（`nvidia-gpu-device-plugin:v0.20.0`） | AMD 插件（`amd-gpu-device-plugin:1.31.0.10`），只暴露设备文件 |
| CDI 规范（`/etc/cdi`、`/var/run/cdi`） | 没有 | 没有 |
| 容器里的结果 | 同一个 slurmd 镜像**不申请 GPU** 时没有 `nvidia-smi`、没有 nvidia 设备、没有 nvidia 库；申请 GPU 后，`nvidia-smi` 等工具和驱动库（`libcuda.so.1`、`libnvidia-ml.so.1`，版本与节点驱动一致）从节点 bind mount 进来（来源是节点根盘 `/dev/vda1`），`NVIDIA_VISIBLE_DEVICES` 是分配到的 GPU 的 UUID；**不含 CUDA 工具包**（没有 `nvcc`、cudart、NCCL） | 只有设备文件，`rocm-smi`、`rocminfo` 都找不到，也没有 ROCm 相关的环境变量 |

注入的路径（NVIDIA，推断）：device plugin 分配 GPU 时设置 `NVIDIA_VISIBLE_DEVICES`，宿主机上的 NVIDIA 容器运行时（hook）据此把设备文件、驱动库和工具放进容器；集群里没有 RuntimeClass，说明节点 containerd 的缺省运行时就带这个能力。两台宿主机都没有 CDI 规范，所以不是走 CDI。

**为什么两家不一样：**

- **NVIDIA：** 驱动用户态库（`libcuda` 等）必须与内核驱动版本严格一致，所以不能放进镜像，只能让运行时从宿主机挂进去；镜像只需 CUDA 工具包。
- **AMD：** ROCm 的设计是用户态软件放在**容器镜像**里（官方 ROCm 镜像就是这样），宿主机只需 `amdgpu` 内核驱动和设备文件，两者版本有一定的兼容范围，所以通常不需要注入，DOKS 的 AMD 节点也没有预装 ROCm 用户态软件。
- AMD 其实也有容器工具包（`amd-ctk`，支持 CDI，用来把 GPU 设备交给容器，见 AMD 的 Instinct 文档）。本集群的 AMD 节点上没有它，我也没找到资料说它会注入 ROCm 用户态库；DOKS 的 AMD device plugin 与它的关系没有核实。

**对本方案的影响：** NVIDIA 节点用上游 slurmd 镜像就能 `nvidia-smi`（`srun -p h100 --gres=gpu:1 nvidia-smi -L` 靠的是节点驱动加运行时注入，不依赖镜像），但跑 CUDA 程序仍需自己提供 CUDA 工具包；注入的驱动库跟着节点走，节点驱动变了重建 pod 才会换（推断）。AMD 节点要用 `rocm-smi`、RCCL、HIP **必须自建镜像**，镜像里的 ROCm 版本要与节点 `amdgpu` 内核驱动兼容（兼容范围没查）。

**复现：** `basic/host-gpu-check.yaml` 起两个只读的临时 pod，把宿主机根目录只读挂到 `/host` 查看；它们是 privileged 的，**用完立即删除**：

``` bash
kubectl apply -f basic/host-gpu-check.yaml
kubectl -n default logs hostcheck-amd; kubectl -n default logs hostcheck-nv
kubectl delete -f basic/host-gpu-check.yaml
```

[↑ 回到目录](#top)

---

<a id="resources"></a>

## 12. K8S 与 Slurm 两层调度器的资源分工：全量托管 vs 切片托管

**一句话：** worker pod 落在 K8S 节点上，节点资源归两层调度器管——**只能让一层真正管资源**：要么 K8S 给 pod 切一片、Slurm 只管这一片（切片托管），要么 pod 不申请 CPU/MEM、Slurm 看到节点全量并接管一切（全量托管）。

**背景：** K8S 有自己的资源管理（CPU/内存的 requests/limits、GPU/RDMA 等 device plugin 资源）；Slurm 也有自己的（`CPUEfctv`、`RealMemory`、cgroup 切分、Gres）。slurmd 注册时上报的节点资源来自两处之一：operator 传 `POD_CPUS`/`POD_MEMORY` 环境变量（pod 声明了 requests/limits 时），或 slurmd 自己探测宿主机（没声明时）。

**原理（两种模式）：**

| | 切片托管 | 全量托管 |
|---|---------|---------|
| pod 的 CPU/MEM requests/limits | **设置**（如 4 核/12GiB） | **不设** |
| Slurm 看到的资源 | 只有 pod 的那一片（`CPUEfctv=4`） | 节点全量（`CPUEfctv=224`，内存为真实值） |
| 资源隔离由谁做 | K8S 切片 + Slurm 在片内再切 | Slurm 的 cgroup 独挑（K8S 只管到 pod 层） |
| 前提 | 节点可共享 | **节点必须独占**（不设 limits 意味着 K8S 不约束、可超卖，同节点别的 pod 会互相踩——GPU 节点靠 GPU 请求天然挡住普通 pod，CPU 节点要用污点显式预留） |
| 代价 | 两个记账口径可能不一致（Slurm 登记宿主机内存而 pod 限得更小 → "内存超登记"，真实可用小于登记值） | K8S 对 pod 内资源占用"失明"——监控、配额、QoS 不再反映实际使用 |

**"全部资源"只指 CPU/内存这类可切分资源。** GPU 和 RDMA 设备**必须**走 K8S 申请（`nvidia.com/gpu`、`amd.com/gpu`、`rdma/fabric*`）——设备文件（`/dev/nvidia*`、`/dev/infiniband/uverbs*`）和网卡接口要由 device plugin/Multus **注入容器**，K8S 是物理设备的守门人，这一层无法绕过。准确表述：**可切分资源交给 Slurm，物理设备仍由 K8S 交割**。

**范围：** 这只关乎计算 worker（NodeSet）；controller/accounting 等管理组件照常设 requests/limits，永远走切片。

**本集群的实测（两个模式各一套集群，对照）：** rx-slurm1（medium.md 6.1）——pod 限 4 核/12GiB，`CPUEfctv=4`，且 `RealMemory=15998`MB > pod 的 12GiB（内存超登记，medium.md 6.4）；rx-slurm2（medium.md 8.1）——CPU/MEM 不设，`CPUEfctv=224/160`、`RealMemory=3612499/1290086`MB 全量无超登记，GPU 节点独占所以可行，作业的 `--mem=0` 与此一致。

[↑ 回到目录](#top)

---

<a id="multus-ns"></a>

## 13. Multus 注解怎么找到 NAD：命名空间解析规则

**一句话：** pod 注解 `k8s.v1.cni.cncf.io/networks` 里写 NAD 名字**不带前缀时，Multus 只在 pod 自己的命名空间里找**——NAD 和 pod 不在同一个 ns 就必须写全 `<ns>/<NAD 名>`。

**背景：** Multus 是 CNI 元插件：读 pod 的 networks 注解，按名字找到 `NetworkAttachmentDefinition`（NAD，定义"附加网卡怎么挂"），把额外网卡挂进 pod。NAD 是 **ns 级资源**——同名 NAD 可以存在于不同命名空间。

**原理：** 解析规则只有一条——注解值里有 `/` 就按 `<ns>/<name>` 找，没有就找 **pod 自己 ns** 里的同名 NAD；找不到就 `FailedCreatePodSandBox: cannot find a network-attachment-definition`。没有"按全集群找"的兜底。所以：

- NAD 和使用它的 pod 在同一 ns → 短名即可；
- 跨 ns 使用 → 必须带 ns 前缀；
- 推论：**把 NAD 建在固定的基础设施 ns（如 `default`），任何 ns 的 pod 都能以 `<ns>/<name>` 引用**——NAD 是"菜单"，天然适合集中定义、跨 ns 消费。

**范围：** 只影响 Multus 的附加网络；pod 缺省的 eth0（CNI 主网络）不走 NAD、与此无关。

**本集群的实测：** 24 个 NAD 建在 `default` ns（medium.md 1.8）；rx-slurm2 的 worker pod 在自己的 ns，注解必须写 `default/roce-net-fabric*-...`——第一版漏了前缀而调度失败，是"每集群一 ns"约定的第一个跨 ns 代价（medium.md 8.4 ②）。

[↑ 回到目录](#top)

---

<a id="usage"></a>

## 14. 使用 Slurm over K8S 的主要方式

**一句话：** 用户使用 Slurm over K8S 的方式和传统 Slurm 集群基本一样：登录到登录节点，用 `sbatch`/`srun` 提交作业，作业在计算节点上运行，结果写到共享存储。区别只在**怎么登录**（入口是 K8S 里的 pod）和**用户身份**（要自己接入身份服务）。

**入口：**

| 入口 | 做法 | 需要什么 | 适合 | 本集群 |
|------|------|----------|------|--------|
| `kubectl exec` 进登录节点 | `kubectl -n slurm exec -it <login pod 名> -- bash` | 这个集群的 kubeconfig | 管理员、少数可信用户 | **主要方式，已验证** |
| SSH 到登录节点 | 设置 `loginsets.<名>.rootSshAuthorizedKeys`，Service 改成 `LoadBalancer`，`ssh -p <端口> root@<地址>`；配了 SSSD 后可用普通用户 | SSH 公钥或身份服务；公网负载均衡器 | 研究人员（传统体验） | 未开启（`ClusterIP`） |
| REST API | 登录节点里 `scontrol token` 生成 JWT，带 `X-SLURM-USER-TOKEN` 头请求 slurmrestd 的 `/slurm/<版本>/...` | JWT；能访问 slurmrestd 的 Service | 程序化提交、流水线、门户 | **已验证**（集群内、root） |
| 在 controller 里执行 | `kubectl -n slurm exec slurm-controller-0 -c slurmctld -- sinfo` | kubeconfig | 管理员快速查看 | 已验证 |
| 进计算节点 | SSH 或 `kubectl exec` 到 slurmd pod；SSH 要 NodeSet 的 `ssh.enabled`，由 `pam_slurm_adopt` 限制会话只能属于该节点上自己的作业 | 见左 | 调试作业 | 未配置 |
| 从 K8S 提交（slurm-bridge） | 用 Pod、Job、JobSet 等 K8S 对象，由 Slurm 决定放在哪 | slurm-bridge | K8S 原生用户 | 不在本方案（见 `slurm-k8s.md` 第 4 节） |

**典型流程**（本集群实测，2026-11-19）：

``` bash
kubectl -n slurm exec -it <login pod 名> -- bash        # 1. 进入登录节点
sinfo                                                   # 2. 看分区和节点
mkdir -p /shared/demo && cat > /shared/demo/gpu-test.sh <<'EOF'      # 3. 在共享目录写脚本
#!/bin/bash
#SBATCH --job-name=gpu-test
#SBATCH --partition=h100
#SBATCH --gres=gpu:1
#SBATCH --output=/shared/demo/%x-%j.out
hostname
nvidia-smi -L
EOF
sbatch /shared/demo/gpu-test.sh                         # 4. 提交：Submitted batch job 16
squeue; cat /shared/demo/gpu-test-16.out; sacct -X -j 16     # 排队情况、输出（计算节点写到 /shared，登录节点直接读）、记账
```

实测：作业 16 在 `h100-0` 上运行，输出 `h100-0` 和 `GPU 0: NVIDIA H100 80GB HBM3`，`sacct` 显示 `COMPLETED 0:0`。常用参数：`-p h100`/`-p mi325` 选分区（GPU 类型，不指定用默认分区 `all`）、`--gres=gpu:1` 申请 GPU、`--constraint=nvidia|amd` 按节点特性选、`-N 2` 两个节点。交互式（`srun --pty bash`）依赖终端，没有测试。

**REST API 提交作业**（依据上游 `docs/usage/restapi-job-submission.md`，本集群验证）：

``` bash
export $(scontrol token)               # 在登录节点里生成 JWT，放进 SLURM_JWT
curl -s -H "X-SLURM-USER-TOKEN: $SLURM_JWT" -H "X-SLURM-USER-NAME: root" http://slurm-restapi:6820/slurm/v0.0.45/ping
curl -s -H "X-SLURM-USER-TOKEN: $SLURM_JWT" -H "X-SLURM-USER-NAME: root" -H "Content-Type: application/json" \
     -X POST http://slurm-restapi:6820/slurm/v0.0.45/job/submit \
     -d '{"job": {"name": "rest-demo", "partition": "h100", "current_working_directory": "/tmp",
          "environment": ["PATH=/usr/local/bin:/usr/bin:/bin"], "nodes": "1", "tasks": 1},
          "script": "#!/bin/bash\nsrun hostname\n"}'
```

实测：`ping` 返回 HTTP 200，`responding: true`；提交返回 `job_id: 15`，作业在 `h100-0` 上 `COMPLETED`。JWT 等同于密码，持有它就能以该用户身份提交作业；生成 JWT 的用户要在登录节点里可解析，计算环境运行作业时也要能解析提交者的 UID 和 GID（生成的配置有 `AuthInfo=use_client_ids`，所以 slurmctld 容器里不需要有这个用户）；路径里的版本号 `v0.0.45` 在 Slurm 26.05.6 上可用，升级后要核对；slurmrestd 的 Service 是 `ClusterIP`（6820），只能在集群内访问。

**SSH 的细节**（上游 `docs/usage/ssh-access.md`）：operator 生成完整的 `sshd_config` 只读挂到 `/etc/ssh/sshd_config`，镜像自带的不生效；登录 pod 总是用它，计算节点 pod 只在 `spec.ssh.enabled` 设置后才用。chart 缺省把登录 Service 设为 `LoadBalancer`，云负载均衡器会断开空闲连接（上游举例 AWS NLB 350 秒、GCP 600 秒、Azure 缺省 4 分钟），而生成的 `sshd_config` 没设 `ClientAliveInterval`，可以用 `extraSshdConfig` 追加 `ClientAliveInterval 60`、`ClientAliveCountMax 3`。`extraSshdConfig` 追加在末尾，而 `sshd_config` 取每个关键字的第一个值，所以 operator 已写过的关键字（`Include`、`UsePAM`、`Subsystem`，登录 pod 还有 `X11Forwarding`，计算节点还有 `AuthenticationMethods`）在这里改不了，要改就通过 pod 模板挂载 `/etc/ssh/sshd_config.d/` 下的片段。本集群实测计算节点容器里有 `sshd` 进程（supervisord 管理），但 values 缺省 `ssh.enabled: false`，二者的关系没有核实。

**用户身份：** 登录节点用 SSSD 提供用户信息，chart 缺省 `sssd.conf` 是 `id_provider = proxy`（读 pod 里的 `/etc/passwd`），所以默认只有 root 等系统账号（**实测登录节点里是 root，作业也以 root 运行**）。多用户使用要接入 LDAP 等身份服务：提供 `sssd.conf`（文件权限必须是 0600，否则 sssd 不启动），通过 Slurm chart 或 Secret 挂载。登录节点和计算节点都要能解析同一个用户（UID、GID 一致）；本集群的 NFS 把 root 写入映射为 `nobody`，用户 UID 要与共享目录的属主规划一致。

**作业的运行环境：** 软件来自 slurmd 镜像（缺省镜像只含 Slurm 和基础工具；要别的软件就自建镜像，或放在 `/shared` 如 conda 环境）；数据在 `/shared`（NFS，与登录节点共享；pod 里其他目录如 `/tmp` 在 pod 重建后丢失）；GPU 由 device plugin 分配（NVIDIA 驱动工具由运行时注入，AMD 没有，见第 11 条）。上游有个例子：自建带 Python 和 JupyterLab 的 slurmd 镜像，用 `sbatch` 启动 JupyterLab（本集群没有试过）；容器作业（`--container-image`）见 `slurm-k8s.md` 3.6。

**与传统 Slurm 集群的差别：** 入口是 pod，登录节点重启后不在 `/shared` 的内容会丢失，用户需要 K8S 权限或你提供 SSH/REST 入口；用户身份要自己接；出问题要看两层（Slurm 层 `sinfo`、`scontrol`、`sacct`，K8S 层 `kubectl describe pod`、`kubectl logs`，后者要管理员操作）；资源上限由节点池决定（每个 NodeSet 的最大副本数受 GPU 节点数限制）。

**本集群的使用现状：** 主要入口是 `kubectl exec` 进登录节点（root）；controller 内执行和集群内 REST API 已验证，SSH 和公网访问未开启；用户只有 root。适用于管理员和少数可信用户做验证和实验；给多个研究人员用，还需要补 SSH 访问、用户账号管理、`/shared` 下的目录和权限规划。

[↑ 回到目录](#top)

---

<a id="scaling"></a>

## 15. Slurm 集群怎么伸缩：底层原理（手动与自动）

**一句话：** 伸缩分**两层**：K8S 节点（节点池）和 Slurm 节点（NodeSet 的副本数）。slurm-operator 把 NodeSet 副本变成 slurmd pod，slurmd 以**动态节点**注册，不用改 `slurm.conf`；缩容时 operator **先让 Slurm 把节点 drain，等作业跑完再删 pod**。自动伸缩就是让 KEDA/HPA 根据 Slurm 的指标去改 NodeSet 的副本数，节点池可以另外开自动伸缩。本集群目前**只有手动伸缩**。

```
  触发：人（kubectl scale / helm upgrade）或 自动伸缩器（KEDA/HPA）
      ▼
  NodeSet.spec.replicas ← scale 子资源
      ▼
  slurm-operator ── 创建 / 删除 slurmd pod ◀── 缩容前先 drain，作业结束才删
      │                                        
      ▼ 
  slurmd pod ── 动态注册 ──▶ slurmctld         K8S 调度器 ──▶ 需要有带 GPU 的节点 ◀── 节点池：手动加节点，或开自动伸缩
```

| 层 | 伸缩什么 | 谁触发 | 本集群 |
|----|----------|--------|--------|
| Slurm 节点 | NodeSet 副本数（slurmd pod） | `kubectl scale`、`helm upgrade`，或 KEDA/HPA | 手动 |
| K8S 节点 | 节点池里的节点数 | `doctl ... node-pool update --count`，或节点池自动伸缩 | 手动（未开自动伸缩） |

两层要配合：只加副本不加节点，新 pod 一直 `Pending`（没有空闲 GPU）；只加节点不加副本，新节点是空的。

**scale 子资源：** 一个资源要能被 `kubectl scale` 和自动伸缩器控制，必须支持 scale 子资源。本集群查到 NodeSet 的 CRD 声明了它：期望副本数 `.spec.replicas`，当前副本数 `.status.replicas`，选择器 `.status.selector`。所以 `kubectl scale nodeset/...`、改 values 后 `helm upgrade`、HPA/KEDA 本质上都是在改 `.spec.replicas`。NodeSet 缺省是 StatefulSet 模式（固定副本数，pod 名带序号）；DaemonSet 模式是每个匹配的 K8S 节点一个 pod，副本数跟着节点数走（本方案没用）。

**为什么扩容不用改 Slurm 配置（动态节点）：** slurmd 启动参数有 `-Z`（动态节点）和 `--conf-server slurm-controller.slurm:6817`（configless），再用 `--conf 'Features=h100,nvidia Gres=gpu:h100:1'` 带上特性和 GPU 资源（pod YAML 里实测）。新 pod 启动就能注册成新节点，节点名是 pod 的 hostname（`<NodeSet 名>-<序号>`）；设备路径靠 `gres.conf` 里按节点名匹配的规则（`NodeName=h100-[0-9]`），名字落在范围内就自动匹配，超过 10 个节点要改规则（推断）。

**扩容的过程（实测）：**

| 步骤 | 发生了什么 | 实测 |
|------|------------|------|
| 1 | 副本数加 1，operator 创建 pod `slurm-worker-h100-1` | 3 秒 |
| 2 | K8S 调度：反亲和要求不与已有 slurmd 同节点，且要 1 张空闲 GPU；有合适节点就调度，没有就 `Pending` | — |
| 3 | 新节点拉取镜像并启动容器 | 镜像约 321MB，拉取 6.1 秒 |
| 4 | slurmd 动态注册，节点变 `idle` | pod Ready 13 秒，Slurm 节点 idle 14 秒 |
| 5 | operator 把 Slurm 节点状态写回 pod condition（如 `SlurmNodeStateIdle`） | — |

总耗时主要取决于有没有现成节点：有节点十几秒；要新增 K8S 节点还要加上节点创建和就绪的时间（这段没有测）。

**缩容的过程：先 drain，作业结束才删 pod**（上游 `docs/concepts/nodeset-controller.md`、`docs/usage/nodeset-operations.md`，并实测）：

1. **选谁：** operator 按一组规则排序，先删前面的：未调度的、`Pending`、未就绪的、`pod-deletion-cost` 低的、被 cordon 的、被标记 `pod-condemned` 的、截止时间早的、**序号大的**、更晚就绪的、更晚创建的；可用注解 `nodeset.slinky.slurm.net/pod-deletion-cost` 指定哪个 pod 更"便宜"。
2. **先 drain：** 给被选中的 pod 加 `pod-condemned` 注解，让 Slurm 把节点 drain（不再接新作业），drain 原因带前缀 `slurm-operator:`。
3. **等作业结束：** 有作业时节点状态是 `drng`（draining，缩容命令发出后 1 秒），作业结束后变 `drain`。**pod 在对应 Slurm 节点完全 drain 之前不会被删除**（上游设计保证）。
4. **删 pod：** 实测有 90 秒作业在跑时缩容，作业完整跑完（`COMPLETED 0:0`），pod 在缩容后 108 秒删除；空闲节点缩容约 10 秒；pod 的 `preStop` 还会再把节点置为 down 并 drain 一次作兜底。
5. **节点记录保留：** 缺省 `pruneSlurmNodeRecords: Never`，pod 没了 `sinfo` 里仍有这个节点（`drain`）；再次扩容时记录被重用，节点自动回到 `idle`；不再使用时可 `scontrol delete nodename=...`。

状态判断（上游）：`Draining` = Drain 标志且节点在忙（Allocated、Mixed 或 Completing）；`Drained` = Drain 标志且不忙；operator 只管理自己设置（带 `slurm-operator:` 前缀）的 drain，管理员用 `scontrol` 设的 drain 不会被它清除。

**运行中作业的保护（PodDisruptionBudget）：** 缺省 `workloadDisruptionProtection: true`。本集群里有 PDB `slurm-workers-pdb-slurm`（`maxUnavailable: 0`），选择带标签 `nodeset.slinky.slurm.net/pod-protect=true` 的 pod；这个标签**由 operator 动态设置**：节点空闲时没有，实测作业开始后约 8 秒出现，作业结束后约 20 多秒才撤掉（延迟应来自调谐周期，推断）。作用：忙碌的 slurmd pod 受 PDB 保护，K8S 的**自愿驱逐**（`kubectl drain`、节点升级、DOKS 的 `cordon-drain-replace`）会被挡住，不会把正在跑作业的 pod 赶走（PDB 的语义，在 DOKS 修复流程里的具体表现没有测）。缩容走的是 operator 自己的 drain 流程，不是驱逐，不受 PDB 限制。

**自动伸缩**（上游 `docs/usage/autoscaling.md`）：

```
slurmctld 指标端点 ──▶ Prometheus ──▶ KEDA ScaledObject（Prometheus 触发器）
                                          │ 创建并驱动 HPA（外部指标 API）
                                          ▼
                              NodeSet 的 scale 子资源 ──▶ replicas 变化
```

- **指标：** Slurm chart 的 `controller.metrics.enabled` 打开 slurmctld 的指标端点，再用 ServiceMonitor 让 Prometheus 采集；上游示例用 `slurm_partition_jobs_pending{partition="all"}`（分区排队作业数）。也可用 CPU、内存或"最大排队作业"等指标。
- **ScaledObject：** 指定目标 `NodeSet`、`minReplicaCount`、`maxReplicaCount`、`idleReplicaCount`（空闲时的副本数，可为 0）、Prometheus 查询和阈值；KEDA 负责 0 与 1 之间的伸缩，并自动创建 HPA 负责 1 以上。上游示例用 `metricType: Value`（总排队数直接和阈值比），缺省的 `AverageValue` 会先除以当前副本数，对"排队作业数"会得到不同的结果。
- **缩到 0：** NodeSet 可缩到 0，分区里没有 slurmd 时作业保持 `PENDING`，有排队作业再扩出来（手动缩到 0 的实测：作业排队不报错，节点回来后自动运行）；自动缩容用的就是上面的流程，不会打断运行中的作业。
- **节点层：** `doctl kubernetes cluster node-pool update <集群> <节点池> --auto-scale --min-nodes <n> --max-nodes <n>` 可让节点池按需增减（`doctl` 帮助里查到的参数）。常见行为是有 pod 因资源不足调度不上就加节点、节点长期空闲就减节点，这是 K8S 集群自动伸缩器的通用机制，**DOKS 的具体规则没有读到也没有验证，GPU 节点能否缩到 0 等细节未知**。
- 两层配合的完整自动链路（推断，没有搭建）：排队作业增多 → KEDA 加副本 → 新 pod `Pending`（没有空闲 GPU 节点）→ 节点池自动伸缩加节点 → pod 调度并启动 → slurmd 注册 → 作业运行；反向是空闲后缩副本再缩节点。

**本集群的现状：** NodeSet 手动伸缩，已实测扩容、缩容（含运行中作业）、缩到 0；**没有**自动伸缩器（没有 Prometheus、KEDA、HPA，`controller.metrics` 未开启）；三个节点池的 `auto_scale` 都未设置；每个 NodeSet 的副本数受对应 GPU 节点数限制；`gres.conf` 规则覆盖 10 个节点；PDB 已启用。实测的扩容过程和命令见 `basic.md` 4.11。

**设计自动伸缩时要考虑：** 指标（排队作业数还是最大排队作业的大小，取决于作业形态；先决定一个节点承载多少排队作业再定阈值）；扩容延迟（有现成节点十几秒，要新增 GPU 节点还要等节点创建，是否保留常驻节点 `minReplicaCount: 1` 取决于对等待的容忍度）；防抖（HPA 有稳定窗口；缩容虽安全，pod 反复重建会让节点反复注册和注销）；粒度（一个 K8S 节点一个 GPU 一个 slurmd pod，扩容单位是一整块 GPU 节点）；多种 GPU 分别伸缩（每个 NodeSet 是独立伸缩单位，`h100` 和 `mi325` 可各自伸缩）；残留的节点记录（`pruneSlurmNodeRecords` 的取值有 `Never` 和 `NodeNotFound`，或手工清理）。

[↑ 回到目录](#top)

---

<a id="fault-handling"></a>

## 16. Slurm over K8S 的故障检测与处理机制

**一句话：** Slurm over K8S 里有**两套**各管一摊的故障机制：K8S 一侧看节点和 pod，Slurm 一侧看 slurmd 和作业。故障处理分三步：**检测**（谁发现）、**传递**（K8S 的判断怎么让 Slurm 知道）、**处理**（谁来 drain、替换、重排），缺一步故障就停在那里。本集群目前**检测有一部分，传递和处理基本没有配置**。

**两类故障：** 节点故障（虚拟机宕机、kubelet 失联、磁盘或内存压力）K8S 和 Slurm 都能看到；**GPU 故障**（掉卡、驱动错误 XID、ECC 错误）而节点本身 `Ready`、slurmd 也正常时，K8S 和 Slurm 默认都发现不了，作业只会失败，只有看 GPU 的组件（device plugin、DCGM 等）才可能发现。

**检测：每一层能发现什么：**

| 层 | 机制 | 能发现的 | 本集群实测 |
|----|------|----------|------------|
| K8S 节点 | 节点状态（`Ready`、`DiskPressure`、`MemoryPressure` 等） | 节点宕机、失联、资源压力 | 正常 |
| DOKS 自带 | 节点状态 `doks.kubernetes.io/NvidiaGpuReady`、`AmdGpuReady` | GPU 监控代理（指标端点）是否响应 | 都是 `True`，原因 `EndpointOK`；反映监控代理，不等于 GPU 健康（推断） |
| device plugin | 每个 GPU 设备有健康状态，在 pod 的 `allocatedResourcesStatus` 里可见 | 部分 GPU 硬件错误；不健康的 GPU 会从可分配资源去掉，新 pod 调度不上 | `Healthy`；NVIDIA 插件对 XID 13、31、43、45、68、109 不判为故障（插件日志） |
| 监控指标 | DCGM、AMD 设备指标 exporter | 温度、ECC、XID 等，要有人采集和告警才有用 | exporter 在，但没有 Prometheus 和告警 |
| Slurm 通信 | slurmctld 与 slurmd 的心跳，`SlurmdTimeout` | slurmd 或节点失联 | `SlurmdTimeout=300` 秒后节点置为 `DOWN` |
| Slurm 健康检查 | `HealthCheckProgram`（周期运行脚本，失败则 drain） | 任何能写进脚本的检查，如 `nvidia-smi`、`rocm-smi` | **未配置**（`null`，`HealthCheckInterval=0`） |

**传递：K8S 的判断怎么让 Slurm 知道**（依据上游 `docs/usage/nodeset-operations.md`）：

- **触发条件是 K8S 节点被 cordon：** 节点被 cordon 时，operator 给该节点上的 slurmd pod 设 `pod-cordon` 注解，并让对应 Slurm 节点 drain（不再接新作业，等运行中的作业结束）。
- **`propagatedNodeConditions` 只改 drain 的原因文字：** 把列出的节点状态类型拼进 Slurm 节点的 drain 原因；它**本身不触发 drain**，所以光配它没用，必须有东西去 cordon 节点。本集群的值是空列表。
- **drain 原因带前缀 `slurm-operator:`**，表示是 operator 设置的；它只管理自己设置的 drain，别的来源（如手工 `scontrol update`）的不会被清除。也可以用节点注解 `node-cordon-reason` 自定义原因。
- **反向：** operator 把 Slurm 节点状态写回 pod 的 condition（如 `SlurmNodeStateIdle`）。

**处理：谁来动手：**

- **K8S 一侧：DOKS 自动节点修复（公有预览，DO 官方文档 2026-08-12）：** Data Plane Operator 监控节点状态，某个 `(type, status)` 满足你写的规则并持续 `duration` 后，通过 DO API **替换整个节点（Droplet）**。动作两种：`cordon-drain-replace`（先 cordon 和 drain 再替换）、`force-replace`（不 drain）；**没有"只告警"的动作**。资源：集群级的 `DataPlaneOperatorConfig`（名字必须是 `user-config`，`enabled: true` 才生效）和 `NodeRemediationConfig`（规则、节点选择、`inFlightLimit`、`startupGracePeriod`）。规则里的状态可以是标准状态（如 `Ready=False`），也可以是自定义状态，**自定义状态不会自动出现**，要用 Node Problem Detector 等在节点上设置。事件记录在 `NodeRemediationConfig` 上。
- **与 slurm-operator 配合的完整链路：** 故障 → 节点状态 → 修复规则匹配 → cordon 并 drain → operator 把 Slurm 节点 drain → 节点被替换 → 新节点上 slurmd pod 重新注册 → 节点回到 idle（整条链路依据官方文档和上游文档推断，没有实测）。
- **Slurm 一侧：** `SlurmdTimeout`（失联超时置 `DOWN`）；`ReturnToService=2`（重新注册后自动恢复，本集群已配置）；`HealthCheckProgram`（**唯一能让 Slurm 自己发现"GPU 坏了但 slurmd 还活着"的办法**，需要 slurmd 容器里有脚本和它依赖的命令：`nvidia-smi` 由运行时注入，AMD 的 `rocm-smi` 不在缺省镜像里，见第 11 条）；手工 `scontrol update nodename=<节点> state=drain reason="..."` 和 `state=resume`，`sinfo -R` 看 down 或 drain 的节点和原因。

**重试语义不同：** K8S 对 `not-ready`、`unreachable` 的 pod 容忍 300 秒（本集群 slurmd pod 的实测配置）后才驱逐；节点被替换意味着节点上的 slurmd pod 和**运行中的作业都会中断**，作业是否自动重排取决于 `--requeue` 等选项和 Slurm 配置（没有测试）；一种 GPU 只有 1 个节点时，替换期间这种 GPU 的算力为零，排队的作业一直等（缩到 0 时的实测：作业保持 `PD`，节点回来后自动运行）。

**本集群的现状：**

| 故障 | 现状 |
|------|------|
| GPU 节点宕机 | K8S 标记 NotReady，Slurm 约 5 分钟后标记 DOWN；**没有任何东西替换节点**，需要人工处理 |
| 节点正常但 GPU 出错 | 只有 device plugin 对部分错误有反应；**Slurm 不知道，没有告警**，作业可能反复失败 |
| 作业运行中节点故障 | 作业会失败，是否自动重排没有测 |

检测：K8S 节点状态、DOKS 的 GPU 状态、device plugin 健康、DCGM/AMD exporter 都在，没有告警系统和 Node Problem Detector；传递：`propagatedNodeConditions` 为空，没有东西去 cordon 故障节点；处理：DOKS 自动修复的 CRD 已存在但没有配置对象（**关闭**），Slurm 没有 `HealthCheckProgram`。示例文件、方案和手工检查命令见 `basic.md` 4.10。

**设计时要考虑：** 检测和处理分开想：先决定哪些信号可信（`Ready=False` 比较可靠，自定义 GPU 信号要自己保证不误报），再决定动作多严厉；替换节点的代价是中断作业和新节点创建时间，`duration` 太短会因短暂抖动误替换，`inFlightLimit` 限制同时替换的节点数；只想要告警而不自动替换时，DOKS 自动修复做不到，要用监控告警单独实现；Slurm 侧健康检查（drain 但不替换）和 K8S 侧修复（更严重时替换）可以叠加。

[↑ 回到目录](#top)
