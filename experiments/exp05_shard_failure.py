"""分片故障注入。事前判据：故障期所有查询明确失败；恢复后逐行匹配 SQLite。

注入动作：删除节点注册项、set_available(False)、替换 scan 令其抛 ConnectionError。
这是可控的内存级不可用模型，不模拟 OS 进程被杀后的持久性。
"""

from unittest.mock import patch
from contextlib import nullcontext

from common.data_gen import generate_orders, generate_users
from query.agg_executor import AggregateExecutor
from query.join_executor import JoinExecutor
from query.sqlite_oracle import SQLiteOracle
from storage.cluster import ShardedCluster
from storage.partitioner import HashPartitioner


def run():
    c = ShardedCluster(HashPartitioner(["shard_0", "shard_1", "shard_2", "shard_3"]))
    c.create_table("users", "user_id")
    c.create_table("orders", "user_id", "order_id")
    users = generate_users(100, seed=42)
    orders = generate_orders(500, 100, seed=42)
    c.batch_insert("users", users)
    c.batch_insert("orders", orders)
    oracle = SQLiteOracle()
    checks = []
    recovered = []
    plans = ("auto", "colocated", "broadcast", "repartition")
    print("Exp-05: 分片缺失、不可用及扫描异常；期望拒绝部分结果，恢复后 SQL MATCH")

    def expect_failure(fault, operation, action):
        try:
            action()
        except ConnectionError as exc:
            record = {"fault": fault, "operation": operation, "rejected": True,
                      "error": type(exc).__name__, "message": str(exc)}
        else:
            record = {"fault": fault, "operation": operation, "rejected": False}
        checks.append(record)
        print(f"  {fault} / {operation}: {'REJECTED' if record['rejected'] else 'UNEXPECTED SUCCESS'}")

    try:
        oracle.load_users_and_orders(users, orders)
        expected = oracle.query("SELECT u.user_id,u.name,o.order_id,o.amount FROM users u "
                                "JOIN orders o ON u.user_id=o.user_id")
        node = c.get_node("shard_2")
        for fault in ("missing_registration", "unavailable_node", "scan_exception"):
            try:
                if fault == "missing_registration":
                    del c._nodes[node.shard_id]
                elif fault == "unavailable_node":
                    node.set_available(False)
                injection = (patch.object(node, "scan", side_effect=ConnectionError("injected scan failure"))
                             if fault == "scan_exception" else nullcontext())
                with injection:
                    for plan in plans:
                        expect_failure(fault, plan, lambda plan=plan: JoinExecutor().execute_join(
                            c, "users", "orders", "user_id", plan))
                if fault != "scan_exception":
                    expect_failure(fault, "COUNT", lambda: AggregateExecutor().execute_aggregate(
                        c, "orders", "COUNT"))
            finally:
                c._nodes[node.shard_id] = node
                node.set_available(True)
            for plan in plans:
                rows, _, _ = JoinExecutor().execute_join(c, "users", "orders", "user_id", plan)
                ok, msg = oracle.compare_join_results(rows, expected, ["user_id", "name", "order_id", "amount"])
                recovered.append({"fault": fault, "plan": plan, "sqlite_match": ok, "rows": len(rows)})
                print(f"  recovery {fault} / {plan}: {msg}")
        count, _ = AggregateExecutor().execute_aggregate(c, "orders", "COUNT")
        passed = all(r["rejected"] for r in checks) and all(r["sqlite_match"] for r in recovered)
        passed = passed and count == {None: 500} and c.total_rows("users") == 100
        print(f"[判定结果] {'PASS' if passed else 'FAIL'}")
        return {"exp_id": "exp_05", "seed": 42, "dataset": {"users": 100, "orders": 500},
                "criteria": "14/14 故障操作被拒绝；12/12 恢复查询逐行匹配；COUNT=500",
                "fault_checks": checks, "recovery_checks": recovered,
                "count_after_recovery": count[None], "passed": passed}
    finally:
        oracle.close()
