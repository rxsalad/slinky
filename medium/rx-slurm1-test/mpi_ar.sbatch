#!/bin/bash
# =============================================================================
# MPI allReduce 1GB × 2 节点（mpi4py，srun --mpi=pmix_v5）——与 ar_1g.sbatch 对照
# =============================================================================
#SBATCH --job-name=mpi-ar
#SBATCH --partition=cpu
#SBATCH -N 2 --ntasks-per-node=1          # 2 节点各 1 rank
#SBATCH --cpus-per-task=2
#SBATCH --mem=6G
#SBATCH --time=00:10:00
#SBATCH --output=/shared/rx-slurm1-test/%x-%j.out
set -e
echo "nodes: $(scontrol show hostnames $SLURM_JOB_NODELIST | tr "\n" " ")"
# pmix_v5：srun 用底座自带的 PMIx/PRRTE 拉起 MPI 进程（比 mpirun-into-srun 的方式干净）
srun --mpi=pmix_v5 python3 /shared/rx-slurm1-test/mpi_allreduce_1g.py
