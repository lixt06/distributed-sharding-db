"""
common/models.py
定义整个项目通用的数据结构和网络传输计数器（TransferMetrics）。
"""

from dataclasses import dataclass, field
from typing import Any, Callable, Dict

# 一行数据就是一个普通的 Python 字典，例如：
# {"user_id": 1, "name": "user_0001", "region": "east", "vip_level": 3}
Row = Dict[str, Any]

# 过滤条件（谓词）就是一个接收 Row 返回 True/False 的函数，例如：
# lambda row: row["amount"] > 1000
Predicate = Callable[[Row], bool]


@dataclass
class TransferMetrics:
    """
    网络传输统计器：记录一次查询中跨分片传输了多少行数据。
    - 成员 A 的分片节点在向外传出数据时调用 record()
    - 成员 B 的查询引擎在广播/重分区传数据时调用 record()
    - 实验脚本直接读取 transferred_rows 作为代价模型的实测依据
    """
    transferred_rows: int = 0
    network_hops: int = 0
    per_shard_sent: Dict[str, int] = field(default_factory=dict)

    def record(self, source_id: str, rows_count: int) -> None:
        """记录某节点向外发送了 rows_count 行数据"""
        if rows_count <= 0:
            return
        self.transferred_rows += rows_count
        self.network_hops += 1
        self.per_shard_sent[source_id] = self.per_shard_sent.get(source_id, 0) + rows_count

    def to_dict(self) -> Dict[str, Any]:
        return {
            "transferred_rows": self.transferred_rows,
            "network_hops": self.network_hops,
            "per_shard_sent": dict(self.per_shard_sent),
        }
