"""
storage/cluster.py [成员 A 负责]
分布式分片集群总管（对应 ICluster 接口）。

设计亮点（答辩易加分）：
  区分 shard_key（分片键：决定数据去哪台机器）和 primary_key（主键：决定单机内唯一行）。
  例如 orders 表可以按 user_id 分片（方便与 users 表做本地化 JOIN），但主键仍是 order_id，
  避免同一个用户的多笔订单互相覆盖！
"""

import threading
from typing import Any, Dict, List, Optional

from common.interfaces import ICluster, IPartitioner, IShardNode
from common.models import Row
from storage.shard_node import ShardNode


class ShardedCluster(ICluster):
    """分布式分片集群路由与元数据管理器"""

    def __init__(self, partitioner: IPartitioner) -> None:
        self._partitioner: IPartitioner = partitioner
        self._nodes: Dict[str, ShardNode] = {
            sid: ShardNode(sid) for sid in partitioner.get_all_shard_ids()
        }
        self._table_shard_keys: Dict[str, str] = {}
        self._table_primary_keys: Dict[str, str] = {}
        self._lock = threading.RLock()

    def create_table(
        self,
        table: str,
        shard_key: str,
        primary_key: Optional[str] = None,
    ) -> None:
        """
        注册一张表。
        - shard_key  : 用于路由定位分片的字段（如 user_id）
        - primary_key: 分片内唯一标识一行数据的字段（默认与 shard_key 相同）
        """
        with self._lock:
            self._table_shard_keys[table] = shard_key
            self._table_primary_keys[table] = primary_key or shard_key

    def get_shard_key(self, table: str) -> str:
        if table not in self._table_shard_keys:
            raise KeyError(f"表 {table} 尚未注册，请先调用 create_table()")
        return self._table_shard_keys[table]

    def get_primary_key(self, table: str) -> str:
        if table not in self._table_primary_keys:
            raise KeyError(f"表 {table} 尚未注册，请先调用 create_table()")
        return self._table_primary_keys[table]

    def list_tables(self) -> List[str]:
        with self._lock:
            return list(self._table_shard_keys.keys())

    def insert(self, table: str, row: Row) -> str:
        """按分片键计算目标分片，并以主键写入该分片，返回落入的 shard_id"""
        with self._lock:
            shard_key = self.get_shard_key(table)
            pk_col = self.get_primary_key(table)
            s_val = row[shard_key]
            pk_val = row[pk_col]
            shard_id = self._partitioner.get_shard_id(s_val)
            self._nodes[shard_id].put(table, pk_val, row)
            return shard_id

    def batch_insert(self, table: str, rows: List[Row]) -> Dict[str, int]:
        """批量插入并返回各分片接收的行数统计"""
        counts: Dict[str, int] = {sid: 0 for sid in self._nodes}
        for row in rows:
            sid = self.insert(table, row)
            counts[sid] = counts.get(sid, 0) + 1
        return counts

    def get(self, table: str, shard_key_val: Any, primary_key_val: Optional[Any] = None) -> Optional[Row]:
        """按分片键路由定位，再按主键精准查询单行"""
        with self._lock:
            pk_val = primary_key_val if primary_key_val is not None else shard_key_val
            shard_id = self._partitioner.get_shard_id(shard_key_val)
            return self._nodes[shard_id].get(table, pk_val)

    def delete(self, table: str, shard_key_val: Any, primary_key_val: Optional[Any] = None) -> bool:
        """按分片键路由定位并删除单行"""
        with self._lock:
            pk_val = primary_key_val if primary_key_val is not None else shard_key_val
            shard_id = self._partitioner.get_shard_id(shard_key_val)
            return self._nodes[shard_id].delete(table, pk_val)

    def get_node(self, shard_id: str) -> ShardNode:
        return self._nodes[shard_id]

    def get_nodes(self) -> List[IShardNode]:
        with self._lock:
            return list(self._nodes.values())

    def get_partitioner(self) -> IPartitioner:
        with self._lock:
            return self._partitioner

    def total_rows(self, table: str) -> int:
        with self._lock:
            return sum(node.row_count(table) for node in self._nodes.values())

    def shard_distribution(self, table: str) -> Dict[str, int]:
        """返回某张表在各个分片上的行数分布（用于观测负载均衡与热点倾斜）"""
        with self._lock:
            return {sid: node.row_count(table) for sid, node in self._nodes.items()}

    def skew_ratio(self, table: str) -> float:
        """计算负载倾斜比 = max(各分片行数) / avg(各分片行数)，越接近 1.0 越均衡"""
        dist = self.shard_distribution(table)
        if not dist:
            return 1.0
        total = sum(dist.values())
        if total == 0:
            return 1.0
        avg = total / len(dist)
        return round(max(dist.values()) / avg, 4)

    # --- 以下内部方法供 resharding.py 在线扩缩容使用 ---
    def _ensure_node(self, shard_id: str) -> ShardNode:
        with self._lock:
            if shard_id not in self._nodes:
                self._nodes[shard_id] = ShardNode(shard_id)
            return self._nodes[shard_id]

    def _remove_node(self, shard_id: str) -> None:
        with self._lock:
            self._nodes.pop(shard_id, None)

    def _set_partitioner(self, new_partitioner: IPartitioner) -> None:
        with self._lock:
            self._partitioner = new_partitioner
