#!/bin/bash
# =============================================================================
# rx-slurm2 跨节点 CPU-only AllReduce：1 GiB × 2 节点，gloo 走 pod eth0 TCP
# 对照：第 7 章同实验（rx-slurm1，busbw 0.19-0.20 GiB/s）
# =============================================================================
#SBATCH --job-name=cpu-tcp-ar
#SBATCH --partition=all
#SBATCH -N 2 --ntasks-per-node=1
#SBATCH --gres=gpu:0
#SBATCH --cpus-per-task=2
#SBATCH --mem=4G
#SBATCH --time=00:10:00
#SBATCH --output=/shared/rx-slurm2-test/%x-%j.out
set -e
export MASTER_ADDR=$(scontrol show hostnames $SLURM_JOB_NODELIST | head -n1)
export MASTER_PORT=29518
echo "nodes: $(scontrol show hostnames $SLURM_JOB_NODELIST | tr '\n' ' ')"
# 用 srun 拉起（每节点一个 rank，不用 mp.spawn——跨节点时进程由 Slurm 管）
srun --mpi=pmix_v5 bash -c "env | grep -q MASTER_ADDR && python3 /shared/rx-slurm2-test/rx2_cpu_tcp_1g.py"
