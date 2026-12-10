"""
tests/test_query.py
针对成员 B（query/）全部核心功能的单元测试，全程使用 SQLiteOracle 对拍验证。
运行方式：python -m unittest tests/test_query.py -v
"""

import unittest

from common.data_gen import generate_orders, generate_users
from query.agg_executor import AggregateExecutor
from query.join_executor import JoinExecutor
from query.optimizer import CostOptimizer
from query.sqlite_oracle import SQLiteOracle
from storage.cluster import ShardedCluster
from storage.partitioner import HashPartitioner


class TestQueryModule(unittest.TestCase):
    def setUp(self) -> None:
        self.users = generate_users(num_users=300, seed=42)
        self.orders = generate_orders(num_orders=1500, num_users=300, seed=42)
        self.oracle = SQLiteOracle()
        self.oracle.load_users_and_orders(self.users, self.orders)
        self.join_exec = JoinExecutor()
        self.agg_exec = AggregateExecutor()
        self.optimizer = CostOptimizer()

    def tearDown(self) -> None:
        self.oracle.close()

    def test_colocated_join_zero_transfer_and_sqlite_match(self) -> None:
        # 两表都按 user_id 分片 -> 触发本地化 JOIN（零网络传输）
        cluster = ShardedCluster(HashPartitioner(["s0", "s1", "s2", "s3"]))
        cluster.create_table("users", shard_key="user_id")
        cluster.create_table("orders", shard_key="user_id", primary_key="order_id")
        cluster.batch_insert("users", self.users)
        cluster.batch_insert("orders", self.orders)

        dist_rows, metrics, strategy = self.join_exec.execute_join(
            cluster,
            "users",
            "orders",
            join_key="user_id",
            strategy="auto",
            left_predicate=lambda u: u["region"] == "east",
            right_predicate=lambda o: o["status"] == "PAID" and o["amount"] > 500,
        )
        self.assertEqual(strategy, "colocated")
        self.assertEqual(metrics.transferred_rows, 0)

        sql_rows = self.oracle.query(
            """
            SELECT u.user_id, u.region, o.order_id, o.amount, o.status
            FROM users u JOIN orders o ON u.user_id = o.user_id
            WHERE u.region = 'east' AND o.status = 'PAID' AND o.amount > 500
            """
        )
        ok, msg = self.oracle.compare_join_results(
            dist_rows, sql_rows, ["user_id", "region", "order_id", "amount", "status"]
        )
        self.assertTrue(ok, msg)

    def test_broadcast_and_repartition_join_match_sqlite_and_pushdown_saves_rows(self) -> None:
        # 两表不按 join_key 分片：users 按 name，orders 按 order_id
        cluster = ShardedCluster(HashPartitioner(["s0", "s1", "s2", "s3"]))
        cluster.create_table("users", shard_key="name", primary_key="user_id")
        cluster.create_table("orders", shard_key="order_id", primary_key="order_id")
        cluster.batch_insert("users", self.users)
        cluster.batch_insert("orders", self.orders)

        sql_rows = self.oracle.query(
            """
            SELECT u.user_id, u.vip_level, o.order_id, o.amount
            FROM users u JOIN orders o ON u.user_id = o.user_id
            WHERE u.vip_level >= 4 AND o.status = 'PAID'
            """
        )

        # 1) 广播 JOIN（开启谓词下推 vs 关闭谓词下推）
        b_rows_pd, b_metrics_pd, _ = self.join_exec.execute_join(
            cluster,
            "users",
            "orders",
            join_key="user_id",
            strategy="broadcast",
            left_predicate=lambda u: u["vip_level"] >= 4,
            right_predicate=lambda o: o["status"] == "PAID",
            pushdown=True,
        )
        b_rows_nopd, b_metrics_nopd, _ = self.join_exec.execute_join(
            cluster,
            "users",
            "orders",
            join_key="user_id",
            strategy="broadcast",
            left_predicate=lambda u: u["vip_level"] >= 4,
            right_predicate=lambda o: o["status"] == "PAID",
            pushdown=False,
        )
        ok1, msg1 = self.oracle.compare_join_results(
            b_rows_pd, sql_rows, ["user_id", "vip_level", "order_id", "amount"]
        )
        self.assertTrue(ok1, msg1)
        self.assertEqual(len(b_rows_pd), len(b_rows_nopd))
        self.assertLess(b_metrics_pd.transferred_rows, b_metrics_nopd.transferred_rows)

        # 2) 重分区 JOIN
        r_rows, r_metrics, _ = self.join_exec.execute_join(
            cluster,
            "users",
            "orders",
            join_key="user_id",
            strategy="repartition",
            left_predicate=lambda u: u["vip_level"] >= 4,
            right_predicate=lambda o: o["status"] == "PAID",
            pushdown=True,
        )
        ok2, msg2 = self.oracle.compare_join_results(
            r_rows, sql_rows, ["user_id", "vip_level", "order_id", "amount"]
        )
        self.assertTrue(ok2, msg2)
        self.assertGreater(r_metrics.transferred_rows, 0)

    def test_partial_aggregations_match_sqlite(self) -> None:
        cluster = ShardedCluster(HashPartitioner(["s0", "s1", "s2", "s3"]))
        cluster.create_table("orders", shard_key="order_id", primary_key="order_id")
        cluster.batch_insert("orders", self.orders)

        for op in ("COUNT", "SUM", "MIN", "MAX", "AVG"):
            col = None if op == "COUNT" else "amount"
            dist_agg, metrics = self.agg_exec.execute_aggregate(
                cluster,
                "orders",
                agg_op=op,
                column=col,
                group_by="status",
                predicate=lambda o: o["amount"] > 100,
            )
            # 两阶段聚合每个分片最多传出 3 个分组，总传输行数 <= 4 * 3 = 12（远小于 1500 行）
            self.assertLessEqual(metrics.transferred_rows, 12)

            sql_expr = "COUNT(*)" if op == "COUNT" else f"{op}(amount)"
            rows = self.oracle.query(
                f"SELECT status, {sql_expr} AS val FROM orders WHERE amount > 100 GROUP BY status"
            )
            sql_agg = {r["status"]: r["val"] for r in rows}
            ok, msg = self.oracle.compare_agg_results(dist_agg, sql_agg)
            self.assertTrue(ok, f"{op} 对拍失败: {msg}")


if __name__ == "__main__":
    unittest.main()
