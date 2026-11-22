#!/bin/bash
# =============================================================================
# PyTorch allReduce 1GB × 2 节点——纯 srun 版（无 torchrun）
# 与 ar_1g.sbatch 对照：启动器 srun 直接拉 python，rendezvous 靠 torch 的
# init_method=tcp://（MASTER_ADDR/PORT 经 export 由 srun 传给各 rank）。
# =============================================================================
#SBATCH --job-name=ar-srun --partition=cpu
#SBATCH -N 2 --ntasks-per-node=1
#SBATCH --cpus-per-task=2
#SBATCH --mem=6G
#SBATCH --time=00:10:00
#SBATCH --output=/shared/rx-slurm1-test/%x-%j.out
set -e
export MASTER_ADDR=$(scontrol show hostnames $SLURM_JOB_NODELIST | head -n1)   # 首节点当 master
export MASTER_PORT=29512
echo "nodes: $(scontrol show hostnames $SLURM_JOB_NODELIST | tr "\n" " ")"
# 无需 --mpi 参数（torch 不消费 PMIx），普通 srun 即可
srun python3 /shared/rx-slurm1-test/allreduce_1g_srun.py
