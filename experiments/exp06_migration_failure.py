"""迁移写入故障与三线程扩缩容。

事前判据：目标 put 抛 OSError 后所有已确认行仍可读，重试后无重复、无旧值覆盖；
并发执行 200 次插入、100 次更新、50 次删除和 400 次存量读取，最终应为 1150 行，逐字段一致。
"""

from unittest.mock import patch

from common.data_gen import generate_users
from experiments.concurrent_scaling import exercise_concurrent_scaling
from storage.cluster import ShardedCluster
from storage.partitioner import HashPartitioner
from storage.resharding import OnlineReshardSession


def run():
    print("Exp-06: 目标分片 put 注入 OSError，恢复重试；三线程并发读写迁移及缩容")
    users = generate_users(300, seed=42)
    c = ShardedCluster(HashPartitioner(["s0", "s1", "s2"]))
    c.create_table("users", "user_id")
    c.batch_insert("users", users)
    session = OnlineReshardSession(c, HashPartitioner(["s0", "s1", "s2", "s3"]))
    uid = next(i for i in range(1, 301) if session.old_partitioner.get_shard_id(i)
               != session.new_partitioner.get_shard_id(i))
    target = c.get_node(session.new_partitioner.get_shard_id(uid))
    rejected = False
    try:
        with patch.object(target, "put", side_effect=OSError("injected target write failure")):
            session.commit()
    except OSError as exc:
        rejected = True
        print(f"  expected failure: {type(exc).__name__}: {exc}")
    readable = sum(c.get("users", row["user_id"]) == row for row in users)
    updated = dict(users[uid - 1], name="latest_after_failure")
    c.insert("users", updated)
    session.commit()
    expected = {r["user_id"]: r for r in users}
    expected[uid] = updated
    recovered = c.total_rows("users") == 300 and all(
        c.get("users", key) == row for key, row in expected.items())
    failure = {"injection": "target.put raises OSError", "rejected": rejected,
               "readable_after_failure": readable, "expected_rows": 300,
               "recovery_match": recovered, "latest_value_preserved": c.get("users", uid) == updated,
               "passed": rejected and readable == 300 and recovered}
    print(f"  故障后逐行可读: {readable}/300；恢复后逐字段一致: {recovered}")
    concurrent = exercise_concurrent_scaling()
    print(f"  并发线程: {concurrent['threads']}；写后校验: {concurrent['writes_verified']}；"
          f"存量读取: {concurrent['reads_verified']}；最终行数: {concurrent['actual_rows']}/1150")
    passed = failure["passed"] and concurrent["passed"]
    print(f"[判定结果] {'PASS' if passed else 'FAIL'}")
    return {"exp_id": "exp_06", "seed": 42,
            "criteria": "故障后300/300可读且恢复逐字段一致；三线程最终1150行，更新保留、删除不复活",
            "write_failure": failure, "concurrent_scaling": concurrent, "passed": passed}
