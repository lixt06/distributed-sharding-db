"""查询边界对拍。事前判据：所有合法布局/策略组合逐行匹配 SQLite；
加盐布局拒绝 colocated；空表聚合与 SQL 一致；同名列明确拒绝，不静默覆盖。
"""

from common.data_gen import generate_orders, generate_users
from query.agg_executor import AggregateExecutor
from query.join_executor import JoinExecutor, _local_hash_join
from query.optimizer import CostOptimizer
from query.sqlite_oracle import SQLiteOracle
from storage.cluster import ShardedCluster
from storage.partitioner import HashPartitioner, RangePartitioner, ConsistentHashPartitioner, SaltedHashPartitioner


def run():
    shards = ["shard_0", "shard_1", "shard_2", "shard_3"]
    users = generate_users(50, seed=42)
    orders = generate_orders(500, 50, seed=42, hot_ratio=0.8, hot_user_ids=(1,))
    factories = {
        "hash": lambda: HashPartitioner(shards),
        "range": lambda: RangePartitioner([(0, 14, shards[0]), (14, 26, shards[1]),
                                           (26, 39, shards[2]), (39, 1000, shards[3])]),
        "consistent": lambda: ConsistentHashPartitioner(shards, 150),
        "salted": lambda: SaltedHashPartitioner(HashPartitioner(shards), {1}),
    }
    records = []
    empty_records = []
    oracle = SQLiteOracle()
    print("Exp-07: 四种布局 x 四种分片键组合 x 四种 JOIN 选择，SQLite 逐行对拍")
    try:
        oracle.load_users_and_orders(users, orders)
        sql = "SELECT u.user_id,u.name,o.order_id,o.amount FROM users u JOIN orders o ON u.user_id=o.user_id"
        expected = oracle.query(sql)
        for layout, factory in factories.items():
            for left_key, right_key in [("user_id", "user_id"), ("vip_level", "user_id"),
                                         ("user_id", "order_id"), ("vip_level", "order_id")]:
                c = ShardedCluster(factory())
                c.create_table("users", left_key, "user_id")
                c.create_table("orders", right_key, "order_id")
                c.batch_insert("users", users)
                c.batch_insert("orders", orders)
                for plan in ("auto", "broadcast", "repartition", "colocated"):
                    allowed = plan != "colocated" or CostOptimizer().can_colocate(c, "users", "orders", "user_id")
                    try:
                        rows, metrics, chosen = JoinExecutor().execute_join(c, "users", "orders", "user_id", plan)
                    except ValueError as exc:
                        record = {"layout": layout, "keys": [left_key, right_key], "plan": plan,
                                  "rejected": True, "message": str(exc), "passed": not allowed}
                    else:
                        ok, _ = oracle.compare_join_results(rows, expected, ["user_id", "name", "order_id", "amount"])
                        record = {"layout": layout, "keys": [left_key, right_key], "plan": plan,
                                  "chosen": chosen, "rows": len(rows), "transferred_rows": metrics.transferred_rows,
                                  "sqlite_match": ok, "passed": allowed and ok}
                    records.append(record)
                    print(f"  {layout} {left_key}/{right_key} {plan}: "
                          f"{'REJECTED' if record.get('rejected') else str(record['rows']) + ' rows'} "
                          f"{'PASS' if record['passed'] else 'FAIL'}")
        empty = ShardedCluster(HashPartitioner(shards))
        empty.create_table("orders", "order_id")
        oracle.load_users_and_orders([], [])
        for op in ("COUNT", "SUM", "MIN", "MAX", "AVG"):
            col = None if op == "COUNT" else "amount"
            actual, _ = AggregateExecutor().execute_aggregate(empty, "orders", op, col)
            expected_value = oracle.query(f"SELECT {op}({col or '*'}) AS v FROM orders")[0]["v"]
            ok = actual == {None: expected_value}
            empty_records.append({"op": op, "expected": expected_value, "actual": actual.get(None), "passed": ok})
            print(f"  empty {op}: {actual} SQLite={expected_value} {'PASS' if ok else 'FAIL'}")
        conflict_rejected = False
        try:
            _local_hash_join([{"k": 1, "name": "left"}], [{"k": 1, "name": "right"}], "k")
        except ValueError:
            conflict_rejected = True
        passed = all(r["passed"] for r in records + empty_records) and conflict_rejected
        print(f"  同名列冲突被拒绝: {conflict_rejected}")
        print(f"[判定结果] {'PASS' if passed else 'FAIL'}")
        return {"exp_id": "exp_07", "seed": 42, "dataset": {"users": 50, "orders": 500, "hot_ratio": 0.8},
                "criteria": "64/64 布局策略检查符合预期；5/5 空聚合匹配 SQL；同名列被拒绝",
                "join_checks": records, "empty_aggregate_checks": empty_records,
                "conflict_rejected": conflict_rejected, "passed": passed}
    finally:
        oracle.close()
