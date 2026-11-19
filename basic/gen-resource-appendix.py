# 生成 basic.md 附录"各命名空间的资源清单"：从集群实时读取四个命名空间（slurm、slinky、mariadb、cert-manager）的资源，
# 输出 Markdown 到标准输出，pod 带运行节点。只读，不改动集群。用法：python3 basic/gen-resource-appendix.py > /tmp/appendix.md
import json, subprocess, datetime, collections

NS = [("slurm", "Slurm 集群和 MariaDB 实例、NFS 的 PVC"),
      ("slinky", "slurm-operator"),
      ("mariadb", "mariadb-operator"),
      ("cert-manager", "cert-manager")]

def k(*args):
    r = subprocess.run(["kubectl"] + list(args) + ["-o", "json"], capture_output=True, text=True)
    if r.returncode:
        return {"items": []}
    return json.loads(r.stdout)

def age(ts):
    t = datetime.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")
    d = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) - t
    h = int(d.total_seconds() // 3600)
    return "%dh%02dm" % (h, int(d.total_seconds() % 3600 // 60)) if h else "%dm" % int(d.total_seconds() // 60)

nodes = k("get", "nodes")
node_pool = {n["metadata"]["name"]: n["metadata"]["labels"].get("doks.digitalocean.com/node-pool", "?") for n in nodes["items"]}

out = []
now = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None).strftime("%Y-%m-%d %H:%M UTC")
out.append("## 附录：各命名空间的资源清单\n")
out.append("本节是 %s 从集群取的实时快照（`kubectl get ... -o json` 生成）：四个由本文档部署创建的命名空间里有什么资源，其中 pod 都标明了运行在哪个节点上。pod 名里的随机后缀、年龄会随重建变化，以实际为准。`kube-system` 里是 DOKS 自带组件，不在此列。\n" % now)

# ---------------- node -> pods summary ----------------
per_node = collections.defaultdict(list)
all_pods = {}
for ns, _ in NS:
    pods = k("get", "pods", "-n", ns)["items"]
    all_pods[ns] = pods
    for p in pods:
        per_node[p["spec"].get("nodeName", "(未调度)")].append("%s/%s" % (ns, p["metadata"]["name"]))

out.append("### 节点上的 pod 汇总\n")
out.append("| 节点 | 节点池 | 本文档部署的 pod |")
out.append("|------|--------|------------------|")
for n in sorted(node_pool, key=lambda x: (node_pool[x], x)):
    pods = sorted(per_node.get(n, []))
    out.append("| `%s` | %s | %s |" % (n, node_pool[n], "、".join("`%s`" % p for p in pods) if pods else "无"))
out.append("")

crd_groups = {"slurm": ["slinky.slurm.net", "k8s.mariadb.com"], "slinky": [], "mariadb": [], "cert-manager": ["cert-manager.io"]}

for ns, desc in NS:
    out.append("### 命名空间 `%s`（%s）\n" % (ns, desc))
    pods = all_pods[ns]
    out.append("**Pod（%d 个）：**\n" % len(pods))
    out.append("| Pod | 就绪 | 状态 | 运行节点 | 节点池 | Pod IP | 重启 | 年龄 |")
    out.append("|-----|------|------|----------|--------|--------|------|------|")
    for p in sorted(pods, key=lambda x: x["metadata"]["name"]):
        cs = p["status"].get("containerStatuses", [])
        total = len(p["spec"]["containers"]) + len([c for c in p["spec"].get("initContainers", []) if c.get("restartPolicy") == "Always"])
        ready = len([c for c in cs if c.get("ready")]) + len([c for c in p["status"].get("initContainerStatuses", [])
                    if c.get("ready") and any(ic["name"] == c["name"] and ic.get("restartPolicy") == "Always" for ic in p["spec"].get("initContainers", []))])
        node = p["spec"].get("nodeName", "(未调度)")
        out.append("| `%s` | %d/%d | %s | `%s` | %s | %s | %d | %s |" % (
            p["metadata"]["name"], ready, total, p["status"]["phase"], node, node_pool.get(node, "?"),
            p["status"].get("podIP", "-"), sum(c.get("restartCount", 0) for c in cs), age(p["metadata"]["creationTimestamp"])))
    out.append("")

    def names(kind, extra=None):
        items = k("get", kind, "-n", ns)["items"]
        return items

    rows = []
    for kind, label in [("deployments", "Deployment"), ("statefulsets", "StatefulSet"), ("daemonsets", "DaemonSet")]:
        for it in names(kind):
            rows.append((label, it["metadata"]["name"], "副本 %s/%s" % (it["status"].get("readyReplicas", 0), it["spec"].get("replicas", it["status"].get("desiredNumberScheduled", "-")))))
    for it in names("services"):
        ports = ",".join("%s/%s" % (p["port"], p["protocol"]) for p in it["spec"].get("ports", []))
        ip = it["spec"].get("clusterIP", "")
        rows.append(("Service", it["metadata"]["name"], "%s，%s，%s" % (it["spec"]["type"], "headless" if ip == "None" else ip, ports)))
    for it in names("persistentvolumeclaims"):
        rows.append(("PVC", it["metadata"]["name"], "%s，%s，%s，%s，卷 %s" % (it["status"]["phase"], it["status"].get("capacity", {}).get("storage", "-"),
                     ",".join(it["spec"].get("accessModes", [])), it["spec"].get("storageClassName") or '无 StorageClass', it["spec"].get("volumeName", "-"))))
    for it in names("poddisruptionbudgets"):
        rows.append(("PodDisruptionBudget", it["metadata"]["name"], "maxUnavailable %s" % it["spec"].get("maxUnavailable")))
    if rows:
        out.append("**工作负载、Service、存储：**\n")
        out.append("| 类型 | 名称 | 说明 |")
        out.append("|------|------|------|")
        for r in rows:
            out.append("| %s | `%s` | %s |" % r)
        out.append("")

    # custom resources
    cr_rows = []
    api = subprocess.run(["kubectl", "api-resources", "--namespaced=true", "--verbs=list", "-o", "name"], capture_output=True, text=True).stdout.split()
    for res in api:
        if any(res.endswith("." + g) for g in crd_groups[ns] + (["slinky.slurm.net", "k8s.mariadb.com", "cert-manager.io"] if ns in ("slinky", "mariadb", "cert-manager") else [])):
            items = k("get", res, "-n", ns)["items"]
            if items:
                cr_rows.append((res.split(".")[0], "、".join("`%s`" % i["metadata"]["name"] for i in items)))
    if cr_rows:
        out.append("**自定义资源（CR）：**\n")
        out.append("| 类型 | 名称 |")
        out.append("|------|------|")
        for r in cr_rows:
            out.append("| %s | %s |" % r)
        out.append("")

    other = []
    for kind, label in [("configmaps", "ConfigMap"), ("secrets", "Secret"), ("serviceaccounts", "ServiceAccount"), ("roles", "Role"), ("rolebindings", "RoleBinding")]:
        its = [i["metadata"]["name"] for i in names(kind)]
        if its:
            other.append((label, len(its), "、".join("`%s`" % n for n in its)))
    if other:
        out.append("**配置、密钥、账号、权限：**\n")
        out.append("| 类型 | 数量 | 名称 |")
        out.append("|------|------|------|")
        for r in other:
            out.append("| %s | %d | %s |" % r)
        out.append("")

out.append("""### 说明

- `Secret` 只列名称，不含内容。`kube-root-ca.crt`（ConfigMap）和 `default`（ServiceAccount）是每个命名空间自带的；`CiliumEndpoint` 是 CNI 为 pod 自动生成的，没有列出。
- 集群级的资源（CRD、webhook 配置、ClusterRole、PV 等）不属于任何命名空间，见第 3 章 3.5 和总览的"存储"表。
- `slinky` 命名空间里的 `certificates`、`issuers`、`certificaterequests` 是 cert-manager 为 operator 的 webhook 创建的资源（见 `basic-concepts.md` 第 1 条）。\n- 重新生成这份清单：`python3 basic/gen-resource-appendix.py`（输出 Markdown，从集群实时读取，只读不改动）；或直接用 `kubectl get pods -A -o wide`、`kubectl -n <命名空间> get all,cm,secret,pvc,sa` 查看。
""")
print("\n".join(out))
