"""
storage/resharding.py [成员 A 负责 - 可选扩展 2]
在线扩缩容与平滑数据迁移：
  1. reshard_cluster()     : 把集群平滑迁移到新分片策略（如 N 从 3 扩到 4 或缩到 2），
                             精确统计搬家行数与迁移比例，保证零数据丢失。
  2. OnlineReshardSession  : 支持“边持续并发写入、边后台迁移”的在线扩容会话，
                             迁移期间通过双路由（新旧协同）+ 原子切换保证读写不断、数据不丢。
"""

from typing import Any, Dict, List, Optional, Tuple

from common.interfaces import IPartitioner
from common.models import Row
from storage.cluster import ShardedCluster


def reshard_cluster(cluster: ShardedCluster, new_partitioner: IPartitioner) -> Dict[str, Any]:
    """
    将集群迁移到新的分片策略（支持扩容新增节点、缩容下线节点、或更换策略）。
    返回详细迁移统计字典：
      {
        "old_shards": [...],
        "new_shards": [...],
        "total_rows": 总行数,
        "moved_rows": 实际发生跨分片搬家的行数,
        "migration_ratio": moved_rows / total_rows,
        "per_table": {table: {"total": ..., "moved": ..., "ratio": ...}}
      }
    """
    with cluster._lock:
        old_shard_ids = cluster.get_partitioner().get_all_shard_ids()
        new_shard_ids = new_partitioner.get_all_shard_ids()

        # 1. 为新增的分片创建节点实例
        for sid in new_shard_ids:
            cluster._ensure_node(sid)

        total_rows = 0
        moved_rows = 0
        per_table: Dict[str, Dict[str, Any]] = {}

        # 2. 逐表扫描并只搬运“归属分片发生变化”的行
        for table in cluster.list_tables():
            shard_key = cluster.get_shard_key(table)
            t_total = 0
            t_moved = 0

            # 先收集所有需要搬家的条目 (old_sid, new_sid, pk, row)
            to_move: List[Tuple[str, str, Any, Row]] = []
            for old_sid in old_shard_ids:
                node = cluster.get_node(old_sid)
                for pk, row in node.export_table_items(table):
                    t_total += 1
                    new_sid = new_partitioner.get_shard_id(row[shard_key])
                    if new_sid != old_sid:
                        to_move.append((old_sid, new_sid, pk, row))

            # 先写目标分片，再删源分片（防止中途异常丢数据）
            for old_sid, new_sid, pk, row in to_move:
                cluster.get_node(new_sid).put(table, pk, row)
                cluster.get_node(old_sid).delete(table, pk)
                t_moved += 1

            total_rows += t_total
            moved_rows += t_moved
            per_table[table] = {
                "total": t_total,
                "moved": t_moved,
                "ratio": round(t_moved / t_total, 4) if t_total > 0 else 0.0,
            }

        # 3. 原子切换路由器并清理已下线的旧分片节点
        cluster._set_partitioner(new_partitioner)
        new_set = set(new_shard_ids)
        for old_sid in old_shard_ids:
            if old_sid not in new_set:
                cluster._remove_node(old_sid)

        return {
            "old_shards": old_shard_ids,
            "new_shards": new_shard_ids,
            "total_rows": total_rows,
            "moved_rows": moved_rows,
            "migration_ratio": round(moved_rows / total_rows, 4) if total_rows > 0 else 0.0,
            "per_table": per_table,
        }


class OnlineReshardSession:
    """
    [扩展 2 进阶演示] 分批在线扩容会话：
    允许在“每搬运一批数据之间”持续穿插新的在线写入与读取请求，
    通过“新路由优先写入 + 读时新旧兜底”机制，验证在线扩容不中断业务、不丢数据。
    """

    def __init__(self, cluster: ShardedCluster, new_partitioner: IPartitioner) -> None:
        self.cluster = cluster
        self.old_partitioner = cluster.get_partitioner()
        self.new_partitioner = new_partitioner
        self.active = False
        self.moved_rows = 0
        self.online_writes_during_migration = 0

        # 预先把新分片节点建好
        for sid in new_partitioner.get_all_shard_ids():
            cluster._ensure_node(sid)
        self.active = True

    def online_insert(self, table: str, row: Row) -> str:
        """迁移期间的在线写入：直接写入新路由目标分片（如果旧分片存在同主键旧值则清理）"""
        with self.cluster._lock:
            shard_key = self.cluster.get_shard_key(table)
            pk_col = self.cluster.get_primary_key(table)
            s_val = row[shard_key]
            pk_val = row[pk_col]

            new_sid = self.new_partitioner.get_shard_id(s_val)
            old_sid = self.old_partitioner.get_shard_id(s_val)
            self.cluster.get_node(new_sid).put(table, pk_val, row)
            if old_sid != new_sid and old_sid in self.cluster._nodes:
                self.cluster.get_node(old_sid).delete(table, pk_val)

            self.online_writes_during_migration += 1
            return new_sid

    def online_get(self, table: str, shard_key_val: Any, primary_key_val: Optional[Any] = None) -> Optional[Row]:
        """迁移期间的在线读取：先查新分片，未命中再回退查旧分片"""
        with self.cluster._lock:
            pk_val = primary_key_val if primary_key_val is not None else shard_key_val
            new_sid = self.new_partitioner.get_shard_id(shard_key_val)
            row = self.cluster.get_node(new_sid).get(table, pk_val)
            if row is not None:
                return row
            old_sid = self.old_partitioner.get_shard_id(shard_key_val)
            if old_sid != new_sid and old_sid in self.cluster._nodes:
                return self.cluster.get_node(old_sid).get(table, pk_val)
            return None

    def migrate_batch(self, table: str, batch_size: int = 200) -> int:
        """搬运一批仍留在旧分片的数据，返回本次实际搬运的行数（返回 0 表示该表已搬完）"""
        with self.cluster._lock:
            shard_key = self.cluster.get_shard_key(table)
            moved_now = 0
            for old_sid in self.old_partitioner.get_all_shard_ids():
                if old_sid not in self.cluster._nodes:
                    continue
                node = self.cluster.get_node(old_sid)
                for pk, row in node.export_table_items(table):
                    new_sid = self.new_partitioner.get_shard_id(row[shard_key])
                    if new_sid != old_sid:
                        self.cluster.get_node(new_sid).put(table, pk, row)
                        node.delete(table, pk)
                        moved_now += 1
                        self.moved_rows += 1
                        if moved_now >= batch_size:
                            return moved_now
            return moved_now

    def commit(self) -> Dict[str, Any]:
        """所有存量搬完后，原子切换集群路由并清理下线分片"""
        with self.cluster._lock:
            # 兜底确保无遗漏
            for table in self.cluster.list_tables():
                while self.migrate_batch(table, batch_size=1000) > 0:
                    pass
            self.cluster._set_partitioner(self.new_partitioner)
            new_set = set(self.new_partitioner.get_all_shard_ids())
            for old_sid in self.old_partitioner.get_all_shard_ids():
                if old_sid not in new_set:
                    self.cluster._remove_node(old_sid)
            self.active = False
            return {
                "moved_rows": self.moved_rows,
                "online_writes_during_migration": self.online_writes_during_migration,
            }
