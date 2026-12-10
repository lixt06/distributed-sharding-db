"""
experiments/exp01_reshard.py [成员 A 负责]
实验一：再分片迁移比例测量 + 一致性哈希对比 + 在线扩缩容验证

观测项与判定标准：
  1. 普通哈希 N 从 3 扩到 4，实测迁移比例应接近理论值 (N_new - 1) / N_new = 75.0%（允许 ±3% 误差）
  2. 一致性哈希（虚拟节点=150）N 从 3 扩到 4，实测迁移比例应接近 1 / N_new = 25.0%（显著低于普通哈希）
  3. 虚拟节点数对比（vnodes=10 vs 150）：虚拟节点越多，负载倾斜比越接近 1.0
  4. 在线扩缩容（3->4 边读写边迁移，再 4->2 缩容）：中途读写全部命中、最终总行数零丢失
"""

from typing import Any, Dict

from common.data_gen import generate_users
from storage.cluster import ShardedCluster
from storage.partitioner import ConsistentHashPartitioner, HashPartitioner
from storage.resharding import OnlineReshardSession, reshard_cluster


def run() -> Dict[str, Any]:
    num_users = 10000
    users = generate_users(num_users=num_users, seed=42)
    shards_3 = ["shard_0", "shard_1", "shard_2"]
    shards_4 = ["shard_0", "shard_1", "shard_2", "shard_3"]
    shards_2 = ["shard_0", "shard_1"]

    print("=" * 68)
    print("Exp-01: 再分片迁移比例测量 (N=3->4) + 一致性哈希对比 + 在线扩缩容")
    print("=" * 68)
    print(f"数据集规模: users = {num_users} 行 (seed=42)")

    # --- 子实验 1A: 普通哈希分片 N=3 -> N=4 ---
    c_hash = ShardedCluster(HashPartitioner(shards_3))
    c_hash.create_table("users", shard_key="user_id")
    c_hash.batch_insert("users", users)
    dist_hash_before = c_hash.shard_distribution("users")

    stat_hash = reshard_cluster(c_hash, HashPartitioner(shards_4))
    dist_hash_after = c_hash.shard_distribution("users")
    theoretical_hash = (4 - 1) / 4  # 75.0%

    print("\n[1A] 普通哈希分片 (N: 3 -> 4)")
    print(f"  扩容前分布: {dist_hash_before}")
    print(f"  扩容后分布: {dist_hash_after}")
    print(
        f"  实际迁移: {stat_hash['moved_rows']}/{stat_hash['total_rows']} "
        f"({stat_hash['migration_ratio']:.2%}) | 理论值 (N-1)/N = {theoretical_hash:.2%}"
    )

    # --- 子实验 1B: 一致性哈希 + 虚拟节点对比 (vnodes=10 vs 150) ---
    vnode_results: Dict[str, Any] = {}
    print("\n[1B] 一致性哈希 + 虚拟节点 (N: 3 -> 4)")
    for vnodes in (10, 150):
        c_ch = ShardedCluster(ConsistentHashPartitioner(shards_3, virtual_nodes=vnodes))
        c_ch.create_table("users", shard_key="user_id")
        c_ch.batch_insert("users", users)
        skew_before = c_ch.skew_ratio("users")

        stat_ch = reshard_cluster(c_ch, ConsistentHashPartitioner(shards_4, virtual_nodes=vnodes))
        skew_after = c_ch.skew_ratio("users")
        dist_after = c_ch.shard_distribution("users")

        vnode_results[f"vnodes_{vnodes}"] = {
            "virtual_nodes": vnodes,
            "moved_rows": stat_ch["moved_rows"],
            "migration_ratio": stat_ch["migration_ratio"],
            "skew_before": skew_before,
            "skew_after": skew_after,
            "dist_after": dist_after,
        }
        print(
            f"  vnodes={vnodes:>3d} | 迁移: {stat_ch['moved_rows']}/{stat_ch['total_rows']} "
            f"({stat_ch['migration_ratio']:.2%}, 理论 ~25.00%) | "
            f"倾斜比: {skew_before:.3f} -> {skew_after:.3f} | 分布: {dist_after}"
        )

    # --- 子实验 1C: 在线扩缩容破坏/并发读写测试 ---
    print("\n[1C] 在线扩缩容（边分批搬迁、边穿插 500 条在线写入与实时读取）")
    c_online = ShardedCluster(ConsistentHashPartitioner(shards_3, virtual_nodes=150))
    c_online.create_table("users", shard_key="user_id")
    c_online.batch_insert("users", users)

    session = OnlineReshardSession(
        c_online, ConsistentHashPartitioner(shards_4, virtual_nodes=150)
    )
    online_writes = 500
    read_hits = 0
    written_ids = []

    # 分 5 轮：每搬一批存量数据，就穿插写入 100 条新数据并即时校验读写可见性
    for batch_idx in range(5):
        session.migrate_batch("users", batch_size=600)
        for offset in range(100):
            uid = num_users + batch_idx * 100 + offset + 1
            row = {
                "user_id": uid,
                "name": f"online_user_{uid}",
                "region": "east",
                "vip_level": 5,
            }
            session.online_insert("users", row)
            written_ids.append(uid)
            # 验证新写入立即可读 + 存量用户也可读
            if session.online_get("users", uid) is not None and session.online_get("users", 1) is not None:
                read_hits += 1

    online_summary = session.commit()
    total_after_scale_out = c_online.total_rows("users")

    # 继续测试在线缩容 4 -> 2
    shrink_stat = reshard_cluster(
        c_online, ConsistentHashPartitioner(shards_2, virtual_nodes=150)
    )
    total_after_scale_in = c_online.total_rows("users")
    all_new_preserved = all(c_online.get("users", uid) is not None for uid in written_ids)

    print(
        f"  在线扩容(3->4)期间穿插写入: {online_writes} 条 | 读写命中: {read_hits}/{online_writes}"
    )
    print(
        f"  扩容后总行数: {total_after_scale_out} (预期 {num_users + online_writes}) | "
        f"缩容(4->2)后总行数: {total_after_scale_in} | 新增数据全部保留: {all_new_preserved}"
    )

    # --- 验收判定 ---
    passed_hash = abs(stat_hash["migration_ratio"] - theoretical_hash) <= 0.03
    ch_150_ratio = vnode_results["vnodes_150"]["migration_ratio"]
    passed_ch = ch_150_ratio < 0.35 and ch_150_ratio < stat_hash["migration_ratio"] * 0.5
    passed_online = (
        read_hits == online_writes
        and total_after_scale_out == num_users + online_writes
        and total_after_scale_in == num_users + online_writes
        and all_new_preserved
    )
    overall_pass = passed_hash and passed_ch and passed_online

    print(f"\n[判定结果] {'PASS' if overall_pass else 'FAIL'}")
    print(f"  - 普通哈希迁移率贴合理论值 75% (±3%): {passed_hash}")
    print(f"  - 一致性哈希迁移率显著降低 (<35%):    {passed_ch}")
    print(f"  - 在线扩缩容零丢失与读写一致:         {passed_online}")

    return {
        "exp_id": "exp_01",
        "dataset_rows": num_users,
        "hash_reshard_3_to_4": {
            "theoretical_ratio": theoretical_hash,
            "moved_rows": stat_hash["moved_rows"],
            "migration_ratio": stat_hash["migration_ratio"],
            "dist_before": dist_hash_before,
            "dist_after": dist_hash_after,
        },
        "consistent_hash_3_to_4": vnode_results,
        "online_scaling": {
            "online_writes_during_migration": online_writes,
            "read_hits": read_hits,
            "moved_rows_scale_out": online_summary["moved_rows"],
            "total_after_scale_out": total_after_scale_out,
            "moved_rows_scale_in_4_to_2": shrink_stat["moved_rows"],
            "total_after_scale_in": total_after_scale_in,
            "all_new_preserved": all_new_preserved,
        },
        "passed": overall_pass,
    }
