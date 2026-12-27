#!/bin/bash
#SBATCH --job-name=ar2n
#SBATCH --partition=mi325x8
#SBATCH --nodes=2
#SBATCH --ntasks-per-node=1
#SBATCH --gres=gpu:8
#SBATCH --cpus-per-task=8
#SBATCH --mem=0
#SBATCH --output=/shared/pyxis-test/ar2n-%j.out

# Multi-node AllReduce sbatch script (POC ch.8). Works for any node count.
#
# WHERE THIS SCRIPT RUNS: on the first node of the allocation (Slurm behavior).
# This is irrelevant to correctness — the script is just an orchestrator;
# MASTER_NODE and NODE_LIST are computed deterministically (sorted hostname
# order, same answer on all nodes) and exported via Slurm env propagation.
#
# WHY NO CONTAINER FLAGS ON SBATCH: pyxis wraps the batch step in a container
# when container flags are given to sbatch — then scontrol/srun are unavailable
# inside the training image. Container flags go on srun.
#
# ENV PROPAGATION: exports here reach containers via Slurm → pyxis forwarding
# (same mechanism that delivers ROCR_VISIBLE_DEVICES).

# Full sorted hostname list (one per line) — each node finds its own position
NODES=$(scontrol show hostnames $SLURM_JOB_NODELIST)
export NODE_LIST="$NODES"

# Master = first node in sorted order (deterministic on all nodes)
MASTER_NODE=$(echo "$NODES" | head -n1)
export MASTER_NODE=$MASTER_NODE
export MASTER_ADDR=${MASTER_NODE}.slurm-workers-rx-pyxis-slurm.rx-pyxis.svc
echo "master=$MASTER_NODE nodes=[$(echo $NODES | tr '\n' ' ')]"

# One srun task per node, each inside a container.
srun --container-name=rocm-pt \
     --container-writable \
     --container-mounts=/shared:/shared \
     --container-image=/shared/rocm-pt.sqsh \
     bash /shared/pyxis-test/8_launch.sh
