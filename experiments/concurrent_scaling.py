"""供实验和回归测试复用的多线程调度：Barrier 确保读写发生在迁移提交前。"""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from common.data_gen import generate_users
from storage.cluster import ShardedCluster
from storage.partitioner import ConsistentHashPartitioner, HashPartitioner
from storage.resharding import OnlineReshardSession, reshard_cluster


def exercise_concurrent_scaling(initial_rows=1000, rounds=5, inserts_per_round=40,
                                updates_per_round=20, deletes_per_round=10):
    users = generate_users(initial_rows, seed=42)
    expected = {r["user_id"]: dict(r) for r in users}
    update_start = initial_rows // 4 + 1
    delete_start = initial_rows // 2 + 1
    for i in range(rounds * updates_per_round):
        expected[update_start + i]["name"] = f"updated_{update_start + i}"
    for i in range(rounds * deletes_per_round):
        del expected[delete_start + i]
    for i in range(rounds * inserts_per_round):
        uid = initial_rows + i + 1
        expected[uid] = {"user_id": uid, "name": f"new_{uid}", "region": "east", "vip_level": 5}
    c = ShardedCluster(HashPartitioner(["s0", "s1", "s2"]))
    c.create_table("users", "user_id")
    c.batch_insert("users", users)
    session = OnlineReshardSession(c, HashPartitioner(["s0", "s1", "s2", "s3"]))
    barrier = Barrier(3, timeout=15)

    def migrate():
        for _ in range(rounds):
            barrier.wait()
            session.migrate_batch("users", 17)
            barrier.wait()
        return session.commit()

    def write():
        verified = 0
        for r in range(rounds):
            barrier.wait()
            if c.active_reshard is not session:
                raise AssertionError("写入未发生在迁移窗口内")
            for i in range(r * updates_per_round, (r + 1) * updates_per_round):
                uid = update_start + i
                c.insert("users", expected[uid])
                if c.get("users", uid) != expected[uid]:
                    raise AssertionError("更新值不可见")
                verified += 1
            for i in range(r * deletes_per_round, (r + 1) * deletes_per_round):
                uid = delete_start + i
                if not c.delete("users", uid) or c.get("users", uid) is not None:
                    raise AssertionError("迁移期删除失败")
                verified += 1
            for i in range(r * inserts_per_round, (r + 1) * inserts_per_round):
                uid = initial_rows + i + 1
                c.insert("users", expected[uid])
                if c.get("users", uid) != expected[uid]:
                    raise AssertionError("新写入不可读")
                verified += 1
            barrier.wait()
        return verified

    def read():
        verified = 0
        for _ in range(rounds):
            barrier.wait()
            if c.active_reshard is not session:
                raise AssertionError("读取未发生在迁移窗口内")
            for uid in range(1, min(80, initial_rows // 4) + 1):
                if c.get("users", uid) != users[uid - 1]:
                    raise AssertionError(f"存量记录丢失或值错误: {uid}")
                verified += 1
            barrier.wait()
        return verified

    def guarded(fn):
        try:
            return fn()
        except BaseException:
            barrier.abort()
            raise

    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(guarded, fn) for fn in (migrate, write, read)]
        migration, writes_verified, reads_verified = [future.result(timeout=30) for future in futures]
    rows = {row["user_id"]: row for node in c.get_nodes() for row in node.scan("users")}
    physical_count = c.total_rows("users")
    expansion_match = rows == expected and physical_count == len(expected)
    reshard_cluster(c, ConsistentHashPartitioner(["s0", "s1"], 150))
    shrink_match = c.total_rows("users") == len(expected) and all(
        c.get("users", uid) == row for uid, row in expected.items())
    deletes_stay_deleted = all(c.get("users", delete_start + i) is None
                               for i in range(rounds * deletes_per_round))
    return {"threads": 3, "rounds": rounds, "initial_rows": initial_rows,
            "inserted": rounds * inserts_per_round, "updated": rounds * updates_per_round,
            "deleted": rounds * deletes_per_round, "writes_verified": writes_verified,
            "reads_verified": reads_verified, "expected_rows": len(expected),
            "actual_rows": c.total_rows("users"), "migration": migration,
            "expansion_match": expansion_match, "shrink_match": shrink_match,
            "deletes_stay_deleted": deletes_stay_deleted,
            "passed": expansion_match and shrink_match and deletes_stay_deleted}
