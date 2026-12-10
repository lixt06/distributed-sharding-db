"""分批在线迁移：集群公开点读写自动使用新旧路由，失败会话可继续执行。"""

from typing import Any, Dict, Optional

from common.interfaces import IPartitioner
from common.models import Row
from storage.cluster import ShardedCluster


def reshard_cluster(cluster: ShardedCluster, new_partitioner: IPartitioner) -> Dict[str, Any]:
    """持集群锁完成迁移；异常时保留双路由会话，恢复故障后可继续 commit。"""
    with cluster._lock:
        cluster.validate_topology()
        if cluster.active_reshard is not None:
            raise RuntimeError("已有迁移会话，请先完成该会话")
        old_ids = cluster.get_partitioner().get_all_shard_ids()
        per_table = {}
        for table in cluster.list_tables():
            key = cluster.get_shard_key(table)
            items = [(node.shard_id, pk, row)
                     for node in cluster.get_nodes()
                     for pk, row in node.export_table_items(table)]
            moved = sum(new_partitioner.get_row_shard_id(row[key], pk) != sid
                        for sid, pk, row in items)
            per_table[table] = {"total": len(items), "moved": moved,
                                "ratio": round(moved / len(items), 4) if items else 0.0}
        session = OnlineReshardSession(cluster, new_partitioner)
        session.commit()
        total = sum(v["total"] for v in per_table.values())
        moved = sum(v["moved"] for v in per_table.values())
        return {"old_shards": old_ids, "new_shards": new_partitioner.get_all_shard_ids(),
                "total_rows": total, "moved_rows": moved,
                "migration_ratio": round(moved / total, 4) if total else 0.0,
                "per_table": per_table}


class OnlineReshardSession:
    """每一批操作持 RLock；批次之间允许其他线程通过普通集群接口读写。

    表的主键和分片键应保持不变。跨分片 JOIN/聚合在提交前明确拒绝，
    避免把迁移中的物理布局当作稳定共置布局。进程重启恢复不在此内存模型内。
    """

    def __init__(self, cluster: ShardedCluster, new_partitioner: IPartitioner) -> None:
        self.cluster = cluster
        self.new_partitioner = new_partitioner
        self.active = False
        self.moved_rows = 0
        self.online_writes_during_migration = 0
        self.online_deletes_during_migration = 0
        with cluster._lock:
            cluster.validate_topology()
            if cluster.active_reshard is not None:
                raise RuntimeError("同一集群不能同时启动两次迁移")
            self.old_partitioner = cluster.get_partitioner()
            for sid in new_partitioner.get_all_shard_ids():
                cluster._ensure_node(sid)
            self.active = True
            cluster._reshard_session = self

    def _check_active(self) -> None:
        if not self.active or self.cluster.active_reshard is not self:
            raise RuntimeError("迁移会话已结束")
        self.cluster.validate_topology()

    def _candidates(self, key: Any, pk: Any):
        return list(dict.fromkeys(
            self.new_partitioner.get_candidate_shard_ids(key, pk)
            + self.old_partitioner.get_candidate_shard_ids(key, pk)))

    def online_insert(self, table: str, row: Row) -> str:
        with self.cluster._lock:
            self._check_active()
            key = row[self.cluster.get_shard_key(table)]
            pk = row[self.cluster.get_primary_key(table)]
            dst = self.new_partitioner.get_row_shard_id(key, pk)
            self.cluster.get_node(dst).put(table, pk, row)
            for sid in self._candidates(key, pk):
                if sid != dst:
                    self.cluster.get_node(sid).delete(table, pk)
            self.online_writes_during_migration += 1
            return dst

    def online_get(self, table: str, shard_key_val: Any,
                   primary_key_val: Optional[Any] = None) -> Optional[Row]:
        with self.cluster._lock:
            self._check_active()
            self.cluster.get_shard_key(table)
            pk = primary_key_val if primary_key_val is not None else shard_key_val
            for sid in self._candidates(shard_key_val, pk):
                row = self.cluster.get_node(sid).get(table, pk)
                if row is not None:
                    return row
            return None

    def online_delete(self, table: str, shard_key_val: Any,
                      primary_key_val: Optional[Any] = None) -> bool:
        with self.cluster._lock:
            self._check_active()
            self.cluster.get_shard_key(table)
            pk = primary_key_val if primary_key_val is not None else shard_key_val
            deleted = False
            for sid in self._candidates(shard_key_val, pk):
                deleted = self.cluster.get_node(sid).delete(table, pk) or deleted
            self.online_deletes_during_migration += 1
            return deleted

    def migrate_batch(self, table: str, batch_size: int = 200) -> int:
        if batch_size <= 0:
            raise ValueError("batch_size 必须大于 0")
        with self.cluster._lock:
            self._check_active()
            key = self.cluster.get_shard_key(table)
            moved = 0
            for sid in self.old_partitioner.get_all_shard_ids():
                node = self.cluster.get_node(sid)
                for pk, row in node.export_table_items(table):
                    dst = self.new_partitioner.get_row_shard_id(row[key], pk)
                    if dst == sid:
                        continue
                    target = self.cluster.get_node(dst)
                    # 上次 put 成功、delete 失败时，新片已有最新值，重试不得覆盖它。
                    if target.get(table, pk) is None:
                        target.put(table, pk, row)
                    node.delete(table, pk)
                    moved += 1
                    self.moved_rows += 1
                    if moved >= batch_size:
                        return moved
            return moved

    def commit(self) -> Dict[str, Any]:
        with self.cluster._lock:
            self._check_active()
            for table in self.cluster.list_tables():
                while self.migrate_batch(table, 1000):
                    pass
            self.cluster._set_partitioner(self.new_partitioner)
            new_ids = set(self.new_partitioner.get_all_shard_ids())
            for sid in self.old_partitioner.get_all_shard_ids():
                if sid not in new_ids:
                    self.cluster._remove_node(sid)
            self.active = False
            self.cluster._reshard_session = None
            return {"moved_rows": self.moved_rows,
                    "online_writes_during_migration": self.online_writes_during_migration,
                    "online_deletes_during_migration": self.online_deletes_during_migration}
