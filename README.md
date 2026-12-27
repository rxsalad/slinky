<a id="top"></a>

# Slinky Lab: Slurm over Kubernetes, a Hands-On Journal

> A complete hands-on record of deploying [Slinky](https://github.com/SlinkyProject/slurm-operator) (Slurm on Kubernetes, Mode A) on DigitalOcean Kubernetes (DOKS): from creating the cluster to running GPU jobs — including **containerized jobs with pyxis + enroot**. Every conclusion comes from real deployments and experiments; anything marked "inferred" or "untested" has not been verified on these clusters.

**Three clusters, one methodology:**

| | basic (nyc2) | medium (sfo2) | containerized-jobs POC (sfo2) |
|---|---|---|---|
| GPUs | 1× single-GPU H100 + 1× single-GPU MI325X | 1× **B300×8** + 1× **MI325X×8** (fabric, with RDMA) | **2× MI325X×8 + 1× MI350X×8** (fabric, K8S 1.37) |
| Shared storage | NFS | DO Spaces + rclone | NFS (dedicated droplet) |
| Focus | Walking the full chain: operator → CR → cluster → jobs | Multi-GPU communication: NVLink/IF in-domain allReduce at 780/297 GiB/s | **Container jobs (pyxis + enroot)**: cross-node GPU Direct RDMA at 337 GiB/s |
| Document | `basic.md` (Chinese) | `medium.md` (Chinese) / `medium-en.md` (English) | `containerized-jobs/` package (bilingual) |

## Documentation Map

| Document | Contents | Language |
|------|------|------|
| **`containerized-jobs/`** | The containerized-jobs POC package (self-contained, shareable as-is): `containerized-jobs-concepts.md` (principles: pyxis/enroot mechanics, namespace inheritance, two-layer image model, isolation) + `containerized-jobs-poc.md` (full experiment record: 9 chapters, all commands and measured results) + every deployment YAML, test script, and raw job output; English versions of both docs included | 中文 + English |
| **`medium-en.md`** | The full medium-cluster journal: cluster → Spaces+rclone shared storage → MariaDB accounting → Slinky operator → custom images → CPU/GPU Slurm clusters → three rounds of AllReduce measurements (bandwidth comparisons and pitfalls included); opens with a [Deployment Overview](medium-en.md#overview), ends with an archive of measured outputs | English |
| `medium.md` | The same journal in Chinese (structure and anchors map one-to-one) | 中文 |
| **`basic.md`** | The basic-cluster journal (single-GPU H100/MI325X): first walk-through of the values → CR → operator → pod → dynamic registration → accounting chain, including scaling and fault-handling experiments | 中文 |
| **`concepts.md`** | 16 concept notes: Operator/CRD, the Helm release ledger, cert-manager, storage (StorageClass/NFS/mountPropagation), MariaDB (TLS/CRDs), the two-scheduler resource split, Multus NAD resolution, scaling and fault-handling mechanisms — grouped in the order you need them while deploying | 中文 |
| **`slurm-k8s.md`** | Integration approaches and design choices: Mode A (Slurm in K8S) vs. Mode B (slurm-bridge) and alternatives, industry practice, selection rationale — including the verified pyxis container-jobs option (§3.6, §8) | 中文 |

## Repository Layout

```
├── medium.md / medium-en.md / basic.md / concepts.md / slurm-k8s.md   # documents
├── containerized-jobs/         # containerized-jobs POC package (self-contained)
│   ├── *.md                    #    concepts/poc docs, Chinese + English, README
│   ├── access/ storage/ rdma/ mariadb/ test-pods/   # deploy YAML (SSH keys, NFS, NAD, MariaDB, test pods)
│   └── rx-pyxis/               #    Slinky values (pyxis NodeSets) + runtime archive + test scripts & evidence
├── medium/                    # all YAML and archives for the medium cluster
│   ├── images/                #    4 Dockerfiles (cpu / login-cpu / b300 / mi325x)
│   ├── rx-slurm1/  rx-slurm2/ #    per-cluster values + SSH overlay + runtime archives (conf/pod/nodeset)
│   ├── rx-slurm1-test/  rx-slurm2-test/   # test code, sbatch scripts, raw outputs
│   └── *.yaml                #    rclone-ds, mariadb, NAD×24, test-server, etc.
└── basic/                     # basic-cluster YAML (NFS, mariadb, values, etc.)
```

## Key Results at a Glance

- **Deployment pattern:** one namespace per Slurm cluster (release = clusterName = ns), one shared MariaDB accounting database (tables isolated by clusterName prefix), shared storage mounted uniformly at `/shared`.
- **Resource split:** GPU nodes use "full ownership" (no CPU/MEM limits — Slurm sees the whole machine, 224/160 cores; devices still handed over by the device plugins); the CPU cluster uses "partitioned ownership" (4 cores/pod). The two modes are compared in `concepts.md` item 12.
- **Bandwidth ladder** (same 1 GiB allReduce): CPU pod TCP 0.20 GiB/s → unlimited cores 0.64 GiB/s → **B300 NVLink 780 GiB/s / MI325X IF 297 GiB/s**.
- **The RDMA dual layer:** `rdma/fabric*` resources (verbs device files) + the Multus NAD annotation (NIC + ULA address) — both are required; cross-namespace NAD references must carry the `default/` prefix.
- **Cross-node GPU Direct RDMA (verified in the POC):** two-node 16-GPU AllReduce at busbw **337 GiB/s** (`NET/IB/0/GDRDMA` confirmed in NCCL logs); single-node 8-GPU at **367 GiB/s** on MI350X.
- **Containerized jobs (verified in the POC):** `srun/sbatch --container-image` works out of the box with upstream `slurmd-pyxis` images (zero custom builds); the enroot container only swaps the rootfs — network/IPC/device views are inherited from the worker pod, so GPU, RDMA verbs, fabric NICs and NFS are all visible (only NFS needs `--container-mounts`). Containers are not a performance boundary.
- **Isolation & pitfalls:** per-job GPU isolation is env-based soft isolation (`ROCR/CUDA_VISIBLE_DEVICES`); hard isolation needs `ConstrainDevices=yes`. MI350X (ionic NIC) requires `libionic1` in the training image — a missing provider makes NCCL silently fall back to TCP. `SLURM_NODEID` can be reversed vs. hostname order — derive rendezvous rank from the sorted node list.

## Suggested Reading

- **To reproduce the deployment:** start from the [Deployment Overview](medium-en.md#overview) in `medium-en.md` and follow the chapters in order — the commands can be copied directly.
- **For containerized jobs (pyxis + enroot):** open `containerized-jobs/README.md` — the package is self-contained (bilingual docs + all artifacts).
- **To understand the principles:** read `concepts.md` item 1 (Operators) first, then look up other items as needed; the hands-on documents cross-link to the concepts throughout.
- **Just the conclusions:** the "Key Results" section above, plus the overviews/TOCs at the top of each document.

---

*All IPs, LB addresses, and digests are point-in-time measured values (basic/medium: 2026-11-21/22; containerized-jobs POC: 2026-12-26/27) that change on rebuild; the documents note the query commands for each.*
