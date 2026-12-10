"""独立 SQL 对拍、路由反例与故障恢复回归，覆盖旧演示遗漏的组合。"""

import sqlite3
import unittest
from unittest.mock import patch

from common.data_gen import generate_orders, generate_users
from common.errors import ShardUnavailableError
from query.agg_executor import AggregateExecutor
from query.join_executor import JoinExecutor, _local_hash_join
from query.optimizer import CostOptimizer
from query.sqlite_oracle import SQLiteOracle
from storage.cluster import ShardedCluster
from storage.partitioner import (
    HashPartitioner, RangePartitioner, ConsistentHashPartitioner, SaltedHashPartitioner,
)
from storage.resharding import OnlineReshardSession, reshard_cluster
from storage.shard_node import ShardNode


SHARDS = ["shard_0", "shard_1", "shard_2", "shard_3"]


def make_cluster(partitioner=None):
    c = ShardedCluster(partitioner or HashPartitioner(SHARDS[:3]))
    c.create_table("users", "user_id")
    c.batch_insert("users", generate_users(100, seed=42))
    return c


class TestQueryRegressions(unittest.TestCase):
    def test_join_layout_matrix_matches_sqlite(self):
        users = generate_users(50, seed=42)
        orders = generate_orders(500, 50, seed=42, hot_ratio=0.8, hot_user_ids=(1,))
        oracle = SQLiteOracle()
        self.addCleanup(oracle.close)
        oracle.load_users_and_orders(users, orders)
        expected = oracle.query("SELECT u.user_id,u.name,u.region,o.order_id,o.amount "
                                "FROM users u JOIN orders o ON u.user_id=o.user_id")
        factories = {
            "hash": lambda: HashPartitioner(SHARDS),
            "range": lambda: RangePartitioner([(0, 14, SHARDS[0]), (14, 26, SHARDS[1]),
                                               (26, 39, SHARDS[2]), (39, 1000, SHARDS[3])]),
            "consistent": lambda: ConsistentHashPartitioner(SHARDS, 150),
            "salted": lambda: SaltedHashPartitioner(HashPartitioner(SHARDS), {1}),
        }
        for name, factory in factories.items():
            for left_key, right_key in [("user_id", "user_id"), ("vip_level", "user_id"),
                                         ("user_id", "order_id"), ("vip_level", "order_id")]:
                c = ShardedCluster(factory())
                c.create_table("users", left_key, "user_id")
                c.create_table("orders", right_key, "order_id")
                c.batch_insert("users", users)
                c.batch_insert("orders", orders)
                for plan in ("auto", "broadcast", "repartition", "colocated"):
                    with self.subTest(layout=name, keys=(left_key, right_key), plan=plan):
                        if plan == "colocated" and not CostOptimizer().can_colocate(
                                c, "users", "orders", "user_id"):
                            with self.assertRaises(ValueError):
                                JoinExecutor().execute_join(c, "users", "orders", "user_id", plan)
                            continue
                        rows, _, _ = JoinExecutor().execute_join(c, "users", "orders", "user_id", plan)
                        ok, msg = oracle.compare_join_results(
                            rows, expected, ["user_id", "name", "region", "order_id", "amount"])
                        self.assertTrue(ok, msg)

    def test_empty_null_and_filtered_aggregates_match_sqlite(self):
        for source in [[], [(1, None, "x"), (2, None, "x"), (3, None, None)],
                       [(1, None, "x"), (2, 8.0, "x"), (3, 4.0, None), (4, None, None)]]:
            c = ShardedCluster(HashPartitioner(SHARDS))
            c.create_table("t", "id")
            c.batch_insert("t", [{"id": i, "v": v, "g": g} for i, v, g in source])
            with sqlite3.connect(":memory:") as db:
                db.execute("CREATE TABLE t(id INTEGER, v REAL, g TEXT)")
                db.executemany("INSERT INTO t VALUES (?,?,?)", source)
                for group in (None, "g"):
                    for filtered in (False, True):
                        for op, col in [("COUNT", None), ("COUNT", "v"), ("SUM", "v"),
                                        ("MIN", "v"), ("MAX", "v"), ("AVG", "v")]:
                            with self.subTest(source=source, group=group, filtered=filtered, op=op, col=col):
                                predicate = (lambda r: r["v"] is not None and r["v"] > 100) if filtered else None
                                actual, _ = AggregateExecutor().execute_aggregate(c, "t", op, col, group, predicate)
                                expression = f"{op}({col or '*'})"
                                sql = "SELECT " + ("g," if group else "") + expression + " FROM t"
                                sql += " WHERE v>100" if filtered else ""
                                sql += " GROUP BY g" if group else ""
                                rows = db.execute(sql).fetchall()
                                expected = dict(rows) if group else {None: rows[0][0]}
                                ok, msg = SQLiteOracle.compare_agg_results(actual, expected)
                                self.assertTrue(ok, msg)

    def test_null_join_keys_do_not_match(self):
        with sqlite3.connect(":memory:") as db:
            db.executescript("CREATE TABLE l(lid,k); CREATE TABLE r(rid,k);"
                             "INSERT INTO l VALUES(1,NULL),(2,7);"
                             "INSERT INTO r VALUES(3,NULL),(4,7);")
            expected = db.execute("SELECT lid,rid FROM l JOIN r ON l.k=r.k").fetchall()
        rows = _local_hash_join([{"lid": 1, "k": None}, {"lid": 2, "k": 7}],
                                [{"rid": 3, "k": None}, {"rid": 4, "k": 7}], "k")
        self.assertEqual([(r["lid"], r["rid"]) for r in rows], expected)

    def test_ambiguous_columns_are_rejected_in_both_build_orders(self):
        left = [{"k": 1, "name": "left"}]
        right = [{"k": 1, "name": "right"}]
        for a, b in [(left, right), (left * 2, right)]:
            with self.assertRaisesRegex(ValueError, "同名非连接列"):
                _local_hash_join(a, b, "k")

    def test_shuffle_counts_actual_unfiltered_destinations(self):
        part = HashPartitioner(["s0", "s1"])
        key = next(k for k in range(100) if part.get_shard_id(k) == "s1")
        c = ShardedCluster(part)
        c.create_table("l", "lid")
        c.create_table("r", "rid")
        # 所有输入均位于 s0，目标均为 s1；每表三行，过滤后每表一行。
        for i in range(3):
            c.get_node("s0").put("l", i, {"lid": i, "k": key})
            c.get_node("s0").put("r", i, {"rid": i, "k": key})
        counts = []
        for pushdown in (True, False):
            rows, metrics, _ = JoinExecutor().execute_join(
                c, "l", "r", "k", "repartition", lambda r: r["lid"] == 0,
                lambda r: r["rid"] == 0, pushdown)
            self.assertEqual(len(rows), 1)
            counts.append(metrics.transferred_rows)
        self.assertEqual(counts, [2, 6])


class TestRoutingAndFaultRegressions(unittest.TestCase):
    def test_three_threads_migrate_read_write_and_shrink(self):
        from experiments.concurrent_scaling import exercise_concurrent_scaling
        result = exercise_concurrent_scaling(400, 2, 20, 10, 5)
        self.assertTrue(result["passed"], result)
        self.assertEqual(result["actual_rows"], 430)
        self.assertEqual(result["writes_verified"], 70)
        self.assertEqual(result["reads_verified"], 160)

    def test_hot_key_crud_is_repeatable_and_upsert_does_not_duplicate(self):
        part = SaltedHashPartitioner(HashPartitioner(SHARDS), {1})
        c = ShardedCluster(part)
        c.create_table("orders", "user_id", "order_id")
        for oid in range(1, 41):
            c.insert("orders", {"user_id": 1, "order_id": oid, "amount": oid})
        for _ in range(8):
            for oid in range(1, 41):
                self.assertEqual(c.get("orders", 1, oid)["amount"], oid)
        c.insert("orders", {"user_id": 1, "order_id": 1, "amount": 999})
        self.assertEqual(c.total_rows("orders"), 40)
        self.assertEqual(c.get("orders", 1, 1)["amount"], 999)
        self.assertTrue(c.delete("orders", 1, 1))
        self.assertFalse(c.delete("orders", 1, 1))
        self.assertIsNone(c.get("orders", 1, 1))

    def test_marking_existing_hot_key_retains_old_records(self):
        part = SaltedHashPartitioner(HashPartitioner(SHARDS))
        c = ShardedCluster(part)
        c.create_table("orders", "user_id", "order_id")
        c.insert("orders", {"user_id": 1, "order_id": 4})
        part.mark_hot_key(1)
        self.assertIsNotNone(c.get("orders", 1, 4))
        c.insert("orders", {"user_id": 1, "order_id": 4, "amount": 20})
        self.assertEqual(c.total_rows("orders"), 1)
        self.assertTrue(c.delete("orders", 1, 4))
        self.assertEqual(c.total_rows("orders"), 0)

    def test_resharding_to_and_from_salted_layout(self):
        c = make_cluster()
        for part in [SaltedHashPartitioner(HashPartitioner(SHARDS), {1, 2}),
                     ConsistentHashPartitioner(SHARDS[:2], 150)]:
            reshard_cluster(c, part)
            self.assertEqual(c.total_rows("users"), 100)
            for row in generate_users(100, seed=42):
                self.assertEqual(c.get("users", row["user_id"]), row)

    def test_missing_shard_fails_closed_and_recovery_restores_results(self):
        c = make_cluster()
        c.create_table("orders", "user_id", "order_id")
        c.batch_insert("orders", generate_orders(500, 100, seed=42))
        removed = c._nodes.pop("shard_1")
        try:
            for plan in ("auto", "colocated", "broadcast", "repartition"):
                with self.subTest(plan=plan), self.assertRaises(ShardUnavailableError):
                    JoinExecutor().execute_join(c, "users", "orders", "user_id", plan)
            with self.assertRaises(ShardUnavailableError):
                AggregateExecutor().execute_aggregate(c, "orders", "COUNT")
            with self.assertRaises(ShardUnavailableError):
                OnlineReshardSession(c, HashPartitioner(SHARDS))
        finally:
            c._nodes["shard_1"] = removed
        rows, _, _ = JoinExecutor().execute_join(c, "users", "orders", "user_id")
        self.assertEqual(len(rows), 500)

    def test_unavailable_shard_blocks_queries_and_point_writes(self):
        c = make_cluster()
        node = c.get_node("shard_1")
        node.set_available(False)
        try:
            for action in [lambda: c.get("users", 1),
                           lambda: c.insert("users", {"user_id": 101}),
                           lambda: AggregateExecutor().execute_aggregate(c, "users", "COUNT")]:
                with self.assertRaises(ShardUnavailableError):
                    action()
        finally:
            node.set_available(True)
        self.assertEqual(c.total_rows("users"), 100)

    def test_scan_and_partial_aggregate_exceptions_are_not_swallowed(self):
        c = make_cluster()
        c.create_table("orders", "user_id", "order_id")
        c.batch_insert("orders", generate_orders(500, 100, seed=42))
        node = c.get_node("shard_1")
        with patch.object(node, "scan", side_effect=ConnectionError("injected scan failure")):
            for plan in ("auto", "colocated", "broadcast", "repartition"):
                with self.assertRaises(ConnectionError):
                    JoinExecutor().execute_join(c, "users", "orders", "user_id", plan)
        with patch.object(node, "local_aggregate", side_effect=ConnectionError("injected aggregate failure")):
            with self.assertRaises(ConnectionError):
                AggregateExecutor().execute_aggregate(c, "orders", "COUNT")

    def test_public_api_uses_dual_routes_and_deletes_do_not_resurrect(self):
        c = make_cluster()
        session = OnlineReshardSession(c, HashPartitioner(SHARDS))
        session.migrate_batch("users", 10)
        for row in generate_users(100, seed=42):
            self.assertEqual(c.get("users", row["user_id"]), row)
        c.insert("users", {"user_id": 1, "name": "updated"})
        c.insert("users", {"user_id": 101, "name": "new"})
        for uid in range(2, 12):
            self.assertTrue(c.delete("users", uid))
        with self.assertRaisesRegex(RuntimeError, "迁移尚未提交"):
            AggregateExecutor().execute_aggregate(c, "users", "COUNT")
        session.commit()
        self.assertEqual(c.get("users", 1)["name"], "updated")
        self.assertEqual(c.get("users", 101)["name"], "new")
        self.assertEqual(c.total_rows("users"), 91)
        for uid in range(2, 12):
            self.assertIsNone(c.get("users", uid))

    def test_target_write_failure_keeps_every_record_readable_and_can_resume(self):
        c = make_cluster()
        session = OnlineReshardSession(c, HashPartitioner(SHARDS))
        uid = next(i for i in range(1, 101) if session.old_partitioner.get_shard_id(i)
                   != session.new_partitioner.get_shard_id(i))
        target = c.get_node(session.new_partitioner.get_shard_id(uid))
        with patch.object(target, "put", side_effect=OSError("injected target write failure")):
            with self.assertRaises(OSError):
                session.commit()
        self.assertTrue(session.active)
        for row in generate_users(100, seed=42):
            self.assertEqual(c.get("users", row["user_id"]), row)
        session.commit()
        self.assertEqual(c.total_rows("users"), 100)

    def test_retry_after_source_delete_failure_keeps_newest_value(self):
        c = make_cluster()
        session = OnlineReshardSession(c, HashPartitioner(SHARDS))
        uid = next(i for i in range(1, 101) if session.old_partitioner.get_shard_id(i)
                   != session.new_partitioner.get_shard_id(i))
        source = c.get_node(session.old_partitioner.get_shard_id(uid))
        with patch.object(source, "delete", side_effect=OSError("injected delete failure")):
            with self.assertRaises(OSError):
                c.insert("users", {"user_id": uid, "name": "latest"})
        self.assertEqual(c.get("users", uid)["name"], "latest")
        session.commit()
        self.assertEqual(c.get("users", uid)["name"], "latest")
        self.assertEqual(c.total_rows("users"), 100)

    def test_session_lifecycle_and_invalid_batch(self):
        c = make_cluster()
        s = OnlineReshardSession(c, HashPartitioner(SHARDS))
        with self.assertRaises(RuntimeError):
            OnlineReshardSession(c, HashPartitioner(SHARDS[:2]))
        with self.assertRaises(ValueError):
            s.migrate_batch("users", 0)
        s.commit()
        with self.assertRaises(RuntimeError):
            s.online_insert("users", {"user_id": 101})

    def test_nested_values_are_isolated_from_callers(self):
        node = ShardNode("s")
        row = {"id": 1, "nested": {"v": [1]}}
        node.put("t", 1, row)
        row["nested"]["v"].append(2)
        fetched = node.get("t", 1)
        fetched["nested"]["v"].append(3)
        self.assertEqual(node.scan("t")[0]["nested"]["v"], [1])


if __name__ == "__main__":
    unittest.main()
