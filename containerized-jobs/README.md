# Slurm-Native Containerized Jobs: POC Package

Software package for the **Slurm-native containerized jobs** POC: running training
containers on Slinky (Slurm on Kubernetes) worker pods with **pyxis + enroot**,
on AMD GPU (MI325X / MI350X) nodes on DOKS (DigitalOcean Kubernetes).

This package is fully self-contained: the two companion documents live here as well.
The directory itself may carry any name — all documents refer to it as "this directory".

| Document | Role |
|----------|------|
| `containerized-jobs-concepts-en.md` | Concepts & design: how pyxis + enroot work, namespace inheritance, GPU/RDMA delivery, isolation model |
| `containerized-jobs-poc-en.md` | The experiment record: step-by-step reproduction guide with all measured results (busbw 367 GiB/s single-node, 337 GiB/s cross-node GPU Direct RDMA) |

Every file here is referenced from the POC document by chapter. The POC doc is the
narrative; this package is the runnable artifact set. **All commands in the POC doc
assume this directory (the package root) as the working directory.**

## Layout

``` text
./                                     # this directory (the package root — name it as you like)
├── README.md                          # This file
├── containerized-jobs-concepts-en.md  # Concepts & design document (English)
├── containerized-jobs-poc-en.md       # Experiment record / reproduction guide (English)
├── access/                            # Node SSH access (public-key injection)
│   └── ssh-key-installer.yaml  #   DaemonSet: installs deployer pubkey into root authorized_keys
├── storage/                    # Shared NFS storage (PV/PVC, native nfs volumes — no CSI)
│   ├── nfs-common-installer.yaml   # DaemonSet: installs nfs-common on every node
│   ├── nfs-store-pv.yaml           # PV + PVC (default ns) for the NFS server
│   └── nfs-test.yaml              # Verification pods (delete after use)
├── rdma/                       # RDMA fabric NIC plumbing
│   ├── network-attachments.yaml   # 8 Multus NADs (host-device, fabric0-7 → pod netns)
│   └── nad-test.yaml              # Temporary pod verifying NIC passthrough (delete after use)
├── mariadb/                    # Slurm accounting database
│   ├── mariadb.yaml               # MariaDB CR (mariadb-operator, 11.8)
│   └── mariadb-test.yaml          # Client verification pod (delete after use)
├── test-pods/                  # Pre-Slinky full-stack verification servers
│   ├── mi325x8-server.yaml         # 2 replicas, rocm/pytorch image, GPU+RDMA+NIC+NFS
│   └── mi350x8-server.yaml         # 1 replica, same + libionic1 (ionic NIC userspace)
└── rx-pyxis/                   # The Slinky cluster itself (release/namespace: rx-pyxis)
    ├── slurm-values.yaml          # Helm values: pyxis NodeSets (mi325x8 ×2 + mi350x8 ×1)
    ├── slurm-values-ssh.yaml      # Login SSH overlay (LB, key from ConfigMap)
    ├── nfs-store-rx-pyxis.yaml    # PV/PVC pair dedicated to the rx-pyxis namespace
    ├── runtime/                    # RUNNING-STATE ARCHIVE — for reference only, do NOT apply
    │   ├── conf/                   #   Generated slurm.conf / slurmdbd.conf / gres.conf / cgroup.conf
    │   └── *.yaml                  #   Generated worker/login pods and NodeSets
    └── test/                       # Chapter 7/8 test scripts + raw measured evidence
        ├── 7_2.sh, 7_2_gpu.py      # In-container full-stack verification (GPU/RDMA/NIC/NFS)
        ├── 7_4_ar_16g.py           # Single-node 8-GPU AllReduce benchmark
        ├── 7_5_isolation.py        # per-job GPU isolation probe (--gres=gpu:4)
        ├── 8_ar2n.sbatch, 8_launch.sh, 8_ar16.py   # Cross-node N×8-GPU AllReduce (any node count)
        └── *.out                   # Raw job outputs — the evidence behind the POC numbers
```

## Reproduction order

Follow `containerized-jobs-poc-en.md` chapters; each step applies files from here:

1. **Cluster** — DOKS with GPU fabric node pools + AMD GPU device plugin (ch. 1)
2. **NFS** — `storage/` (ch. 2)
3. **RDMA NICs** — `rdma/` (ch. 3)
4. **Full-stack check** — `test-pods/` (ch. 4, delete afterwards)
5. **MariaDB** — `mariadb/` (ch. 5)
6. **Slinky deploy** — `rx-pyxis/` values via the slurm chart (ch. 6)
7. **Container jobs** — `rx-pyxis/test/` scripts run from the login pod (ch. 7-8)

## Notes

- **Node/pool/IP names are environment-specific.** Cluster name, namespace (`rx-pyxis`),
  node pool names, and all IPs in these files match the POC environment
  (`rs-slinky-poc`, sfo2) — adjust to your own before applying.
- **No secrets in the repo.** SSH keys come from a ConfigMap you create at deploy
  time; the MariaDB password Secret is copied from the `mariadb` namespace.
- **`rx-pyxis/runtime/` is an archive**, captured from the running POC cluster for
  diffing/debugging. It is not input to any deploy step.
- **`*.out` files are measured evidence** from the actual jobs (NCCL logs, benchmark
  outputs) backing the numbers in the POC document. Keep them with the package.
- The MI350X training image needs `libionic1` (ionic NIC userspace provider) baked
  in — see POC ch. 4.3. Without it, NCCL silently falls back to TCP.
