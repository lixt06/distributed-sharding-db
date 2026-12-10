"""
experiments/exp04_query_bench.py [成员 B 负责]
实验四：同一数据集下各策略传输行数/耗时对比 + 谓词下推对比 + SQLite 全量对拍

满足验收口径：
  1. 跨分片 JOIN（本地化 / 广播 / 重分区）与 5 种部分聚合结果，全部与单机 SQLite 对拍一致
  2. 给出同一数据集上各策略的传输行数与耗时对比表（含谓词下推开启 vs 关闭）
"""

import time
from typing import Any, Dict, List

from common.data_gen import generate_orders, generate_users
from query.agg_executor import AggregateExecutor
from query.join_executor import JoinExecutor
from query.sqlite_oracle import SQLiteOracle
from storage.cluster import ShardedCluster
from storage.partitioner import HashPartitioner


def run() -> Dict[str, Any]:
    num_users = 1500
    num_orders = 15000
    shards = ["shard_0", "shard_1", "shard_2", "shard_3"]

    users = generate_users(num_users=num_users, seed=42)
    orders = generate_orders(num_orders=num_orders, num_users=num_users, seed=42)

    # 1. 构建单机 SQLite 标准裁判
    oracle = SQLiteOracle()
    oracle.load_users_and_orders(users, orders)

    # 2. 构建两个集群：
    #    - c_colocated : 两表都按 user_id 分片（支持本地化 JOIN）
    #    - c_unaligned : users 按 name 分片、orders 按 order_id 分片（测试广播 & 重分区）
    c_colocated = ShardedCluster(HashPartitioner(shards))
    c_colocated.create_table("users", shard_key="user_id")
    c_colocated.create_table("orders", shard_key="user_id", primary_key="order_id")
    c_colocated.batch_insert("users", users)
    c_colocated.batch_insert("orders", orders)

    c_unaligned = ShardedCluster(HashPartitioner(shards))
    c_unaligned.create_table("users", shard_key="name", primary_key="user_id")
    c_unaligned.create_table("orders", shard_key="order_id", primary_key="order_id")
    c_unaligned.batch_insert("users", users)
    c_unaligned.batch_insert("orders", orders)

    join_exec = JoinExecutor()
    agg_exec = AggregateExecutor()

    print("=" * 80)
    print("Exp-04: 跨分片查询策略性能对比表 + 谓词下推对比 + SQLite 全量对拍")
    print("=" * 80)
    print(f"数据集: users={num_users} 行, orders={num_orders} 行, 分片数 N={len(shards)}")
    print("测试 SQL: SELECT u.user_id, u.region, o.order_id, o.amount FROM users u JOIN orders o")
    print("          ON u.user_id = o.user_id WHERE u.region='east' AND o.status='PAID' AND o.amount>1000\n")

    sql_join_rows = oracle.query(
        """
        SELECT u.user_id, u.region, o.order_id, o.amount
        FROM users u JOIN orders o ON u.user_id = o.user_id
        WHERE u.region = 'east' AND o.status = 'PAID' AND o.amount > 1000
        """
    )

    left_pred = lambda u: u["region"] == "east"
    right_pred = lambda o: o["status"] == "PAID" and o["amount"] > 1000
    compare_cols = ["user_id", "region", "order_id", "amount"]

    plans = [
        ("colocated (pushdown=ON)", c_colocated, "colocated", True),
        ("broadcast (pushdown=ON)", c_unaligned, "broadcast", True),
        ("broadcast (pushdown=OFF)", c_unaligned, "broadcast", False),
        ("repartition (pushdown=ON)", c_unaligned, "repartition", True),
        ("repartition (pushdown=OFF)", c_unaligned, "repartition", False),
    ]

    print(f"{'执行策略':<28s} | {'传输行数':>9s} | {'耗时(ms)':>9s} | {'结果行数':>8s} | {'SQLite对拍':>10s}")
    print("-" * 80)

    join_bench: List[Dict[str, Any]] = []
    all_join_ok = True

    for label, cluster_obj, strat, pd_flag in plans:
        t0 = time.perf_counter()
        dist_rows, metrics, _ = join_exec.execute_join(
            cluster_obj,
            "users",
            "orders",
            join_key="user_id",
            strategy=strat,
            left_predicate=left_pred,
            right_predicate=right_pred,
            pushdown=pd_flag,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 3)
        ok, _ = oracle.compare_join_results(dist_rows, sql_join_rows, compare_cols)
        all_join_ok = all_join_ok and ok

        join_bench.append({
            "plan": label,
            "strategy": strat,
            "pushdown": pd_flag,
            "transferred_rows": metrics.transferred_rows,
            "elapsed_ms": elapsed_ms,
            "result_rows": len(dist_rows),
            "sqlite_match": ok,
        })
        print(
            f"{label:<28s} | {metrics.transferred_rows:>9d} | {elapsed_ms:>9.3f} | "
            f"{len(dist_rows):>8d} | {'MATCH' if ok else 'MISMATCH':>10s}"
        )

    # --- 部分聚合对拍对比 ---
    print("\n[两阶段部分聚合对比（orders WHERE amount > 500 GROUP BY status）]")
    print(f"{'聚合算子':<10s} | {'传输行数':>9s} | {'对比全表压缩率':>14s} | {'耗时(ms)':>9s} | {'SQLite对拍':>10s}")
    print("-" * 80)

    agg_bench: List[Dict[str, Any]] = []
    all_agg_ok = True

    for op in ("COUNT", "SUM", "MIN", "MAX", "AVG"):
        col = None if op == "COUNT" else "amount"
        t0 = time.perf_counter()
        dist_agg, metrics = agg_exec.execute_aggregate(
            c_unaligned,
            "orders",
            agg_op=op,
            column=col,
            group_by="status",
            predicate=lambda o: o["amount"] > 500,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 3)

        sql_expr = "COUNT(*)" if op == "COUNT" else f"{op}(amount)"
        sql_res = oracle.query(
            f"SELECT status, {sql_expr} AS val FROM orders WHERE amount > 500 GROUP BY status"
        )
        sql_agg = {r["status"]: r["val"] for r in sql_res}
        ok, _ = oracle.compare_agg_results(dist_agg, sql_agg)
        all_agg_ok = all_agg_ok and ok

        saved_ratio = round(1.0 - metrics.transferred_rows / num_orders, 5)
        agg_bench.append({
            "agg_op": op,
            "transferred_rows": metrics.transferred_rows,
            "saved_ratio": saved_ratio,
            "elapsed_ms": elapsed_ms,
            "result": dist_agg,
            "sqlite_match": ok,
        })
        print(
            f"{op:<10s} | {metrics.transferred_rows:>9d} | {saved_ratio:>13.2%} | "
            f"{elapsed_ms:>9.3f} | {'MATCH' if ok else 'MISMATCH':>10s}"
        )

    oracle.close()

    # 校验谓词下推确实显著减少了传输行数
    b_on = next(x["transferred_rows"] for x in join_bench if x["plan"] == "broadcast (pushdown=ON)")
    b_off = next(x["transferred_rows"] for x in join_bench if x["plan"] == "broadcast (pushdown=OFF)")
    r_on = next(x["transferred_rows"] for x in join_bench if x["plan"] == "repartition (pushdown=ON)")
    r_off = next(x["transferred_rows"] for x in join_bench if x["plan"] == "repartition (pushdown=OFF)")
    pushdown_effective = (b_on < b_off) and (r_on < r_off)

    overall_pass = all_join_ok and all_agg_ok and pushdown_effective
    print(f"\n[判定结果] {'PASS' if overall_pass else 'FAIL'}")
    print(f"  - 全部 5 种 JOIN 方案与 SQLite 对拍一致:    {all_join_ok}")
    print(f"  - 全部 5 种部分聚合与 SQLite 对拍一致:      {all_agg_ok}")
    print(f"  - 谓词下推显著减少跨分片传输行数:           {pushdown_effective}")

    return {
        "exp_id": "exp_04",
        "dataset": {"users": num_users, "orders": num_orders, "shards": len(shards)},
        "join_benchmark": join_bench,
        "aggregation_benchmark": agg_bench,
        "passed": overall_pass,
    }
