#!/bin/bash
# =============================================================================
# MI325X 单节点 8-GPU AllReduce 16GB × 8 rank（sbatch + mp.spawn, RCCL over IF）
# 与 B300 的 NCCL/NVLink 结果对照（第 9 章）
# =============================================================================
#SBATCH --job-name=mi325-ar
#SBATCH --partition=mi325
#SBATCH -N 1 --ntasks-per-node=1
#SBATCH --gres=gpu:8
#SBATCH --cpus-per-task=8
#SBATCH --mem=0
#SBATCH --time=00:15:00
#SBATCH --output=/shared/rx-slurm2-test/%x-%j.out
set -e
export MASTER_ADDR=127.0.0.1
export MASTER_PORT=29517
echo "node: $(hostname)  gpus: 8"
echo "HIP_VISIBLE_DEVICES=$HIP_VISIBLE_DEVICES  AMD_VISIBLE_DEVICES=$AMD_VISIBLE_DEVICES"
echo "---"
python3 /shared/rx-slurm2-test/mi325_ar_16g.py
