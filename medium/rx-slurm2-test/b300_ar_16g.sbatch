#!/bin/bash
# =============================================================================
# B300 单节点 8-GPU AllReduce 16GB × 8 rank（sbatch + mp.spawn, NCCL over NVLink）
# 与第 7 章（pod TCP 0.2 GiB/s）和第 8 章 test-server 直测对照
# =============================================================================
#SBATCH --job-name=b300-ar
#SBATCH --partition=b300
#SBATCH -N 1 --ntasks-per-node=1
#SBATCH --gres=gpu:8
#SBATCH --cpus-per-task=8
#SBATCH --mem=0
#SBATCH --time=00:15:00
#SBATCH --output=/shared/rx-slurm2-test/%x-%j.out
set -e
export MASTER_ADDR=127.0.0.1        # 单节点，localhost 做 rendezvous
export MASTER_PORT=29516
echo "node: $(hostname)  gpus: $(nvidia-smi -L | wc -l)"
nvidia-smi -L | head -2
echo "---"
python3 /shared/rx-slurm2-test/b300_ar_16g.py
