"""
experiments/exp03_join_flip.py [成员 B 负责]
实验三：广播 JOIN vs 重分区 JOIN 策略翻转临界点实验

理论推导（分片数 N=4，两表均未按 join_key 分片）：
  - 广播传输行数   = (N - 1) * |S|
  - 重分区传输行数 ≈ ((N - 1) / N) * (|R| + |S|)
  - 临界点方程：(N - 1) * |S| = ((N - 1) / N) * (|R| + |S|)
    解得理论翻转临界点：|S|^* = |R| / (N - 1)
  - 固定大表 |R| = 9,000 行、N = 4 => 理论临界点 |S|^* = 9,000 / 3 = 3,000 行！
    (|S| < 3000 时广播更省；|S| > 3000 时重分区更省)
"""

from typing import Any, Dict, List

from common.data_gen import generate_orders, generate_users
from query.join_executor import JoinExecutor
from query.optimizer import CostOptimizer
from storage.cluster import ShardedCluster
from storage.partitioner import HashPartitioner


def run() -> Dict[str, Any]:
    shards = ["shard_0", "shard_1", "shard_2", "shard_3"]
    n = len(shards)
    big_rows = 9000
    theoretical_threshold = big_rows / (n - 1)  # 3000.0
    small_sizes = [500, 1500, 2500, 3000, 3500, 4500, 6000]

    optimizer = CostOptimizer()
    join_exec = JoinExecutor(optimizer)

    print("=" * 76)
    print("Exp-03: 跨分片 JOIN 策略翻转临界点实验 (Broadcast vs Repartition)")
    print("=" * 76)
    print(f"固定大表 orders = {big_rows} 行, 分片数 N = {n}")
    print(f"理论临界点公式 |S|^* = |R| / (N - 1) = {big_rows} / {n - 1} = {theoretical_threshold:.0f} 行\n")
    print(
        f"{'小表|S|':>8s} | {'广播预估':>8s} | {'广播实测':>8s} | "
        f"{'重分区预估':>10s} | {'重分区实测':>10s} | {'优化器选择':>12s} | {'实测更优':>11s}"
    )
    print("-" * 76)

    records: List[Dict[str, Any]] = []
    flip_interval = None
    prev_winner = None

    for s_size in small_sizes:
        users = generate_users(num_users=s_size, seed=42)
        orders = generate_orders(num_orders=big_rows, num_users=s_size, seed=42)

        # 刻意让两表都不按 user_id 分片（users 按 name，orders 按 order_id），公平对比广播与重分区
        cluster = ShardedCluster(HashPartitioner(shards))
        cluster.create_table("users", shard_key="name", primary_key="user_id")
        cluster.create_table("orders", shard_key="order_id", primary_key="order_id")
        cluster.batch_insert("users", users)
        cluster.batch_insert("orders", orders)

        auto_choice, est_costs = optimizer.choose_best_join_strategy(
            cluster, "users", "orders", join_key="user_id"
        )
        _, m_broadcast, _ = join_exec.execute_join(
            cluster, "users", "orders", join_key="user_id", strategy="broadcast"
        )
        _, m_repart, _ = join_exec.execute_join(
            cluster, "users", "orders", join_key="user_id", strategy="repartition"
        )

        actual_winner = (
            "broadcast" if m_broadcast.transferred_rows <= m_repart.transferred_rows else "repartition"
        )
        if prev_winner == "broadcast" and actual_winner == "repartition" and flip_interval is None:
            flip_interval = [records[-1]["small_table_rows"], s_size]
        prev_winner = actual_winner

        rec = {
            "small_table_rows": s_size,
            "est_broadcast": est_costs["broadcast"],
            "actual_broadcast": m_broadcast.transferred_rows,
            "est_repartition": est_costs["repartition"],
            "actual_repartition": m_repart.transferred_rows,
            "optimizer_choice": auto_choice,
            "actual_winner": actual_winner,
        }
        records.append(rec)

        print(
            f"{s_size:>8d} | {est_costs['broadcast']:>8d} | {m_broadcast.transferred_rows:>8d} | "
            f"{est_costs['repartition']:>10d} | {m_repart.transferred_rows:>10d} | "
            f"{auto_choice:>12s} | {actual_winner:>11s}"
        )

    # 验收判定：低于临界点（500, 1500）广播更优，高于临界点（4500, 6000）重分区更优，翻转点落在 [2500, 3500] 内
    low_ok = all(r["actual_winner"] == "broadcast" for r in records if r["small_table_rows"] <= 2500)
    high_ok = all(r["actual_winner"] == "repartition" for r in records if r["small_table_rows"] >= 3500)
    flip_matches_theory = (
        flip_interval is not None
        and flip_interval[0] <= theoretical_threshold <= flip_interval[1]
    )
    overall_pass = low_ok and high_ok and flip_matches_theory

    print(f"\n实测策略翻转区间: {flip_interval} (理论临界点 = {theoretical_threshold:.0f})")
    print(f"[判定结果] {'PASS' if overall_pass else 'FAIL'}")
    print(f"  - 小表 <= 2500 时广播更优:           {low_ok}")
    print(f"  - 小表 >= 3500 时重分区更优:         {high_ok}")
    print(f"  - 实测翻转区间精准包含理论值 3000:   {flip_matches_theory}")

    return {
        "exp_id": "exp_03",
        "num_shards": n,
        "big_table_rows": big_rows,
        "theoretical_threshold": theoretical_threshold,
        "actual_flip_interval": flip_interval,
        "curve": records,
        "passed": overall_pass,
    }
