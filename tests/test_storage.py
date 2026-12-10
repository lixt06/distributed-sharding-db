"""
tests/test_storage.py
针对成员 A（storage/）全部核心功能与两项扩展的自动化单元测试。
运行方式：python -m unittest tests/test_storage.py -v
"""

import unittest

from common.data_gen import generate_orders, generate_users
from common.models import TransferMetrics
from storage.cluster import ShardedCluster
from storage.partitioner import (
    ConsistentHashPartitioner,
    HashPartitioner,
    RangePartitioner,
    SaltedHashPartitioner,
)
from storage.resharding import OnlineReshardSession, reshard_cluster
from storage.shard_node import ShardNode


class TestStorageModule(unittest.TestCase):
    def test_shard_node_crud_and_pushdown(self) -> None:
        node = ShardNode("shard_0")
        node.put("orders", 1, {"order_id": 1, "amount": 50.0, "status": "PAID"})
        node.put("orders", 2, {"order_id": 2, "amount": 300.0, "status": "PAID"})
        node.put("orders", 3, {"order_id": 3, "amount": 500.0, "status": "CANCELLED"})

        self.assertEqual(node.get("orders", 2)["amount"], 300.0)
        self.assertEqual(node.row_count("orders"), 3)

        # 测试谓词下推：只传出 status == PAID 且 amount > 100 的 1 行
        metrics = TransferMetrics()
        rows = node.scan(
            "orders",
            predicate=lambda r: r["status"] == "PAID" and r["amount"] > 100,
            metrics=metrics,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["order_id"], 2)
        self.assertEqual(metrics.transferred_rows, 1)

        # 测试本地部分聚合（含 AVG 返回 (sum, count)）
        agg_metrics = TransferMetrics()
        avg_partial = node.local_aggregate(
            "orders", "AVG", column="amount", group_by="status", metrics=agg_metrics
        )
        self.assertEqual(avg_partial["PAID"], (350.0, 2))
        self.assertEqual(avg_partial["CANCELLED"], (500.0, 1))
        self.assertEqual(agg_metrics.transferred_rows, 2)  # 只传出 2 个分组

        self.assertTrue(node.delete("orders", 3))
        self.assertIsNone(node.get("orders", 3))

    def test_hash_and_range_partitioner(self) -> None:
        hp = HashPartitioner(["s0", "s1", "s2"])
        # 相同 key 多次路由结果必须完全稳定
        self.assertEqual(hp.get_shard_id(12345), hp.get_shard_id(12345))

        rp = RangePartitioner([(1, 501, "s0"), (501, 1001, "s1")])
        self.assertEqual(rp.get_shard_id(1), "s0")
        self.assertEqual(rp.get_shard_id(500), "s0")
        self.assertEqual(rp.get_shard_id(501), "s1")
        self.assertEqual(rp.get_shard_id(9999), "s1")  # 上界兜底

    def test_cluster_distinct_shard_key_and_primary_key(self) -> None:
        # orders 按 user_id 分片，但按 order_id 作为主键，同一用户多笔订单不会互相覆盖
        cluster = ShardedCluster(HashPartitioner(["s0", "s1", "s2"]))
        cluster.create_table("orders", shard_key="user_id", primary_key="order_id")

        cluster.insert("orders", {"order_id": 101, "user_id": 7, "amount": 10.0})
        cluster.insert("orders", {"order_id": 102, "user_id": 7, "amount": 20.0})
        self.assertEqual(cluster.total_rows("orders"), 2)
        self.assertEqual(cluster.get("orders", shard_key_val=7, primary_key_val=101)["amount"], 10.0)
        self.assertEqual(cluster.get("orders", shard_key_val=7, primary_key_val=102)["amount"], 20.0)

    def test_reshard_hash_vs_consistent_hash(self) -> None:
        users = generate_users(num_users=2000, seed=42)

        # 1) 普通哈希：N=3 -> N=4，理论迁移比例约 75%
        c_hash = ShardedCluster(HashPartitioner(["s0", "s1", "s2"]))
        c_hash.create_table("users", shard_key="user_id")
        c_hash.batch_insert("users", users)
        stat_hash = reshard_cluster(c_hash, HashPartitioner(["s0", "s1", "s2", "s3"]))
        self.assertEqual(c_hash.total_rows("users"), 2000)
        self.assertGreater(stat_hash["migration_ratio"], 0.65)
        self.assertLess(stat_hash["migration_ratio"], 0.85)

        # 2) 一致性哈希 + 虚拟节点：N=3 -> N=4，理论迁移比例约 25%
        ch3 = ConsistentHashPartitioner(["s0", "s1", "s2"], virtual_nodes=150)
        c_ch = ShardedCluster(ch3)
        c_ch.create_table("users", shard_key="user_id")
        c_ch.batch_insert("users", users)

        ch4 = ConsistentHashPartitioner(["s0", "s1", "s2", "s3"], virtual_nodes=150)
        stat_ch = reshard_cluster(c_ch, ch4)
        self.assertEqual(c_ch.total_rows("users"), 2000)
        self.assertGreater(stat_ch["migration_ratio"], 0.15)
        self.assertLess(stat_ch["migration_ratio"], 0.35)

    def test_online_reshard_with_concurrent_writes_and_shrink(self) -> None:
        users = generate_users(num_users=500, seed=42)
        cluster = ShardedCluster(ConsistentHashPartitioner(["s0", "s1", "s2"], virtual_nodes=100))
        cluster.create_table("users", shard_key="user_id")
        cluster.batch_insert("users", users)

        # 在线扩容到 4 节点，迁移途中穿插写入 50 条新用户并即时读取验证
        new_part = ConsistentHashPartitioner(["s0", "s1", "s2", "s3"], virtual_nodes=100)
        session = OnlineReshardSession(cluster, new_part)

        # 搬一批 -> 写一批 -> 读验证
        session.migrate_batch("users", batch_size=50)
        for uid in range(501, 551):
            row = {"user_id": uid, "name": f"new_{uid}", "region": "east", "vip_level": 5}
            session.online_insert("users", row)
            self.assertEqual(session.online_get("users", uid)["name"], f"new_{uid}")
        # 存量数据在迁移中途也能正常读到
        self.assertEqual(session.online_get("users", 1)["user_id"], 1)

        summary = session.commit()
        self.assertEqual(summary["online_writes_during_migration"], 50)
        self.assertEqual(cluster.total_rows("users"), 550)
        self.assertEqual(len(cluster.get_nodes()), 4)

        # 再测试缩容 4 -> 2，数据依然一条不丢
        reshard_cluster(cluster, ConsistentHashPartitioner(["s0", "s1"], virtual_nodes=100))
        self.assertEqual(cluster.total_rows("users"), 550)
        self.assertEqual(len(cluster.get_nodes()), 2)

    def test_hotspot_skew_and_salted_mitigation(self) -> None:
        hot_orders = generate_orders(num_orders=2000, num_users=200, seed=42, hot_ratio=0.8, hot_user_ids=(1,))

        # 未治理：80% 流量全砸向 user_id=1 所在的单分片
        c_raw = ShardedCluster(HashPartitioner(["s0", "s1", "s2", "s3"]))
        c_raw.create_table("orders", shard_key="user_id", primary_key="order_id")
        c_raw.batch_insert("orders", hot_orders)
        raw_skew = c_raw.skew_ratio("orders")
        self.assertGreater(raw_skew, 2.5)

        # 加盐治理后：热点 user_id=1 被打散到 4 个分片，倾斜比大幅趋近 1.0
        salted = SaltedHashPartitioner(HashPartitioner(["s0", "s1", "s2", "s3"]), hot_keys={1})
        c_fixed = ShardedCluster(salted)
        c_fixed.create_table("orders", shard_key="user_id", primary_key="order_id")
        c_fixed.batch_insert("orders", hot_orders)
        fixed_skew = c_fixed.skew_ratio("orders")
        self.assertLess(fixed_skew, 1.2)


if __name__ == "__main__":
    unittest.main()
