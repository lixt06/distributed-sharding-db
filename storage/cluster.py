"""
storage/cluster.py [成员 A 负责]
分布式分片集群总管（对应 ICluster 接口）。

设计亮点（答辩易加分）：
  区分 shard_key（分片键：决定数据去哪台机器）和 primary_key（主键：决定单机内唯一行）。
  例如 orders 表可以按 user_id 分片（方便与 users 表做本地化 JOIN），但主键仍是 order_id，
  避免同一个用户的多笔订单互相覆盖！
"""

import threading
from contextlib import contextmanager
from typing import Any, Dict, List, Optional

from common.interfaces import ICluster, IPartitioner, IShardNode
from common.errors import ShardUnavailableError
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
        self._reshard_session = None

    def _expected_shard_ids(self) -> List[str]:
        ids = self._partitioner.get_all_shard_ids()
        if self._reshard_session is not None:
            ids = list(dict.fromkeys(ids + self._reshard_session.new_partitioner.get_all_shard_ids()))
        return ids

    def validate_topology(self) -> None:
        """缺失节点不能被解释成空表；迁移窗口显式包含新旧两套路由。"""
        with self._lock:
            expected = self._expected_shard_ids()
            missing = set(expected) - self._nodes.keys()
            if missing:
                raise ShardUnavailableError(f"缺失分片: {sorted(missing)}")
            if set(self._nodes) != set(expected):
                raise ShardUnavailableError("节点注册表与路由配置不一致")
            for sid in expected:
                self._nodes[sid].check_available()

    @contextmanager
    def query_guard(self):
        """单进程模拟器在一次查询中固定路由与数据；迁移期拒绝跨片查询。"""
        with self._lock:
            self.validate_topology()
            if self._reshard_session is not None:
                raise RuntimeError("迁移尚未提交，跨分片查询请在提交后重试；点读写仍可用")
            yield

    @property
    def active_reshard(self):
        """异常中断的迁移保留会话，可修复故障后继续 commit。"""
        return self._reshard_session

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
            if self._reshard_session is not None:
                raise RuntimeError("迁移期间不能更改表结构")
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
            self.validate_topology()
            if self._reshard_session is not None:
                return self._reshard_session.online_insert(table, row)
            shard_key = self.get_shard_key(table)
            pk_col = self.get_primary_key(table)
            s_val = row[shard_key]
            pk_val = row[pk_col]
            shard_id = self._partitioner.get_row_shard_id(s_val, pk_val)
            self._nodes[shard_id].put(table, pk_val, row)
            for sid in self._partitioner.get_candidate_shard_ids(s_val, pk_val):
                if sid != shard_id:
                    self._nodes[sid].delete(table, pk_val)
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
            self.get_shard_key(table)
            self.validate_topology()
            if self._reshard_session is not None:
                return self._reshard_session.online_get(table, shard_key_val, primary_key_val)
            pk_val = primary_key_val if primary_key_val is not None else shard_key_val
            for sid in self._partitioner.get_candidate_shard_ids(shard_key_val, pk_val):
                row = self._nodes[sid].get(table, pk_val)
                if row is not None:
                    return row
            return None

    def delete(self, table: str, shard_key_val: Any, primary_key_val: Optional[Any] = None) -> bool:
        """按分片键路由定位并删除单行"""
        with self._lock:
            self.get_shard_key(table)
            self.validate_topology()
            if self._reshard_session is not None:
                return self._reshard_session.online_delete(table, shard_key_val, primary_key_val)
            pk_val = primary_key_val if primary_key_val is not None else shard_key_val
            deleted = False
            for sid in self._partitioner.get_candidate_shard_ids(shard_key_val, pk_val):
                deleted = self._nodes[sid].delete(table, pk_val) or deleted
            return deleted

    def get_node(self, shard_id: str) -> ShardNode:
        try:
            node = self._nodes[shard_id]
        except KeyError:
            raise ShardUnavailableError(f"缺失分片: {shard_id}") from None
        node.check_available()
        return node

    def get_nodes(self) -> List[IShardNode]:
        with self._lock:
            self.validate_topology()
            return [self._nodes[sid] for sid in self._expected_shard_ids()]

    def get_partitioner(self) -> IPartitioner:
        with self._lock:
            return self._partitioner

    def total_rows(self, table: str) -> int:
        with self._lock:
            self.get_shard_key(table)
            nodes = self.get_nodes()
            if self._reshard_session is not None:
                # 一次 put 成功、delete 失败时物理上可能重复；逻辑行按主键计数。
                return len({pk for node in nodes for pk, _ in node.export_table_items(table)})
            return sum(node.row_count(table) for node in nodes)

    def shard_distribution(self, table: str) -> Dict[str, int]:
        """返回某张表在各个分片上的行数分布（用于观测负载均衡与热点倾斜）"""
        with self._lock:
            return {node.shard_id: node.row_count(table) for node in self.get_nodes()}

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
