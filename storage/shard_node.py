"""
storage/shard_node.py [成员 A 负责]
单个分片存储节点实现（对应 IShardNode 接口）。

核心职责：
  1. put / get / delete：按表名 -> 主键在本地字典中读写行数据（深拷贝隔离，防止外部误改）
  2. scan：支持传入 predicate 在分片本地先过滤（谓词下推），只传出满足条件的行并计入 metrics
  3. local_aggregate：在分片本地先算部分聚合（SUM/COUNT/MIN/MAX/AVG），大幅减少网络传输
"""

import threading
from copy import deepcopy
from typing import Any, Dict, List, Optional, Tuple

from common.interfaces import IShardNode
from common.errors import ShardUnavailableError
from common.models import Predicate, Row, TransferMetrics


class ShardNode(IShardNode):
    """单个分片节点的内存存储引擎（线程安全，支持在线扩容期间并发读写）"""

    def __init__(self, shard_id: str) -> None:
        self.shard_id = shard_id
        # 数据结构：{table_name: {primary_key: row_dict}}
        self._tables: Dict[str, Dict[Any, Row]] = {}
        self._lock = threading.RLock()
        self._available = True

    def set_available(self, available: bool) -> None:
        """可复现的内存级节点故障开关；恢复后保留内存数据，不模拟进程重启。"""
        with self._lock:
            self._available = available

    def check_available(self) -> None:
        if not self._available:
            raise ShardUnavailableError(f"分片不可用: {self.shard_id}")

    def put(self, table: str, key: Any, row: Row) -> None:
        """写入或更新一行数据"""
        with self._lock:
            self.check_available()
            if table not in self._tables:
                self._tables[table] = {}
            self._tables[table][key] = deepcopy(row)

    def get(self, table: str, key: Any) -> Optional[Row]:
        """按主键读取一行数据，不存在返回 None"""
        with self._lock:
            self.check_available()
            row = self._tables.get(table, {}).get(key)
            return deepcopy(row) if row is not None else None

    def delete(self, table: str, key: Any) -> bool:
        """按主键删除一行数据，成功返回 True"""
        with self._lock:
            self.check_available()
            tbl = self._tables.get(table)
            if tbl is not None and key in tbl:
                del tbl[key]
                return True
            return False

    def scan(
        self,
        table: str,
        predicate: Optional[Predicate] = None,
        metrics: Optional[TransferMetrics] = None,
    ) -> List[Row]:
        """
        扫描该分片中指定表的数据。
        - 谓词下推：若提供 predicate，在分片本地先过滤，不满足条件的行绝不传出网络。
        - 传输统计：若提供 metrics，记录实际传出的行数。
        """
        with self._lock:
            self.check_available()
            rows = deepcopy(list(self._tables.get(table, {}).values()))

        if predicate is not None:
            result = [dict(r) for r in rows if predicate(r)]
        else:
            result = [dict(r) for r in rows]

        if metrics is not None:
            metrics.record(self.shard_id, len(result))
        return result

    def local_aggregate(
        self,
        table: str,
        agg_op: str,
        column: Optional[str] = None,
        group_by: Optional[str] = None,
        predicate: Optional[Predicate] = None,
        metrics: Optional[TransferMetrics] = None,
    ) -> Dict[Any, Any]:
        """
        在分片本地执行第一阶段“部分聚合”。
        支持：COUNT / SUM / MIN / MAX / AVG
        注意：AVG 不能直接把各分片的平均值再求平均，必须返回 (local_sum, local_count)
              交由协调者累加后再相除！
        """
        op = agg_op.upper()
        if op not in ("COUNT", "SUM", "MIN", "MAX", "AVG"):
            raise ValueError(f"不支持的聚合操作: {agg_op}")
        if op != "COUNT" and column is None:
            raise ValueError(f"聚合操作 {op} 必须指定列名 column")

        with self._lock:
            self.check_available()
            rows = deepcopy(list(self._tables.get(table, {}).values()))

        # 先执行本地谓词过滤
        if predicate is not None:
            rows = [r for r in rows if predicate(r)]

        # 按 group_by 分桶（未指定 group_by 时全部归入键 None）
        buckets: Dict[Any, List[Row]] = {}
        if group_by is None:
            buckets[None] = []
        for r in rows:
            gkey = r[group_by] if group_by is not None else None
            buckets.setdefault(gkey, []).append(r)

        partial: Dict[Any, Any] = {}
        for gkey, group_rows in buckets.items():
            if op == "COUNT":
                if column is None:
                    partial[gkey] = len(group_rows)
                else:
                    partial[gkey] = sum(1 for r in group_rows if r.get(column) is not None)
            else:
                vals = [r[column] for r in group_rows if r.get(column) is not None]
                if not vals:
                    partial[gkey] = None
                    continue
                if op == "SUM":
                    partial[gkey] = sum(vals)
                elif op == "MIN":
                    partial[gkey] = min(vals)
                elif op == "MAX":
                    partial[gkey] = max(vals)
                elif op == "AVG":
                    # 返回 (局部总和, 局部个数) 二元组
                    partial[gkey] = (sum(vals), len(vals))

        # 网络只传输“分组数量”这么多条极小的中间结果，而不是原始行数
        if metrics is not None:
            metrics.record(self.shard_id, len(partial))
        return partial

    def row_count(self, table: str) -> int:
        with self._lock:
            self.check_available()
            return len(self._tables.get(table, {}))

    def export_table_items(self, table: str) -> List[Tuple[Any, Row]]:
        """导出该分片某张表的全部 (primary_key, row) 供在线扩缩容迁移使用"""
        with self._lock:
            self.check_available()
            tbl = self._tables.get(table, {})
            return [(k, deepcopy(v)) for k, v in tbl.items()]

    def list_tables(self) -> List[str]:
        with self._lock:
            self.check_available()
            return list(self._tables.keys())
