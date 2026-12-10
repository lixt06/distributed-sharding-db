"""
common/interfaces.py
成员 A（存储与分片路由）和成员 B（查询引擎与优化）之间的“插座协议”。
只要双方遵守这里的接口签名，就可以完全并行开发、互不卡脖子。
"""

from abc import ABC, abstractmethod
from contextlib import nullcontext
from typing import Any, Dict, List, Optional

from common.models import Predicate, Row, TransferMetrics


class IShardNode(ABC):
    """[成员 A 实现，成员 B 调用] 单个分片节点对外提供的能力"""

    shard_id: str

    @abstractmethod
    def put(self, table: str, key: Any, row: Row) -> None:
        """向指定表写入或更新一行数据"""

    @abstractmethod
    def get(self, table: str, key: Any) -> Optional[Row]:
        """按 key 读取一行数据，不存在返回 None"""

    @abstractmethod
    def delete(self, table: str, key: Any) -> bool:
        """按 key 删除一行数据，成功返回 True"""

    @abstractmethod
    def scan(
        self,
        table: str,
        predicate: Optional[Predicate] = None,
        metrics: Optional[TransferMetrics] = None,
    ) -> List[Row]:
        """
        扫描该分片中指定表的数据。
        - 如果传入 predicate，则在分片本地先过滤（谓词下推），只传出满足条件的行。
        - 如果传入 metrics，则把传出的行数记入网络传输统计。
        """

    @abstractmethod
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
        在分片本地执行部分聚合（支持 SUM / COUNT / MIN / MAX / AVG）。
        返回格式：{group_key: partial_state}，未指定 group_by 时 group_key 为 None。
        只把聚合后的极小中间结果计入 metrics。
        """

    @abstractmethod
    def row_count(self, table: str) -> int:
        """返回该分片某张表的当前行数（供代价模型估算）"""


class IPartitioner(ABC):
    """[成员 A 实现] 分片策略接口（哈希分片 / 范围分片 / 一致性哈希）"""

    @abstractmethod
    def get_shard_id(self, key: Any) -> str:
        """根据分片键 key 计算目标分片 ID"""

    @abstractmethod
    def get_all_shard_ids(self) -> List[str]:
        """返回当前所有活跃分片 ID 列表"""

    def get_row_shard_id(self, key: Any, primary_key: Any) -> str:
        """按记录定位；普通策略只依赖分片键，热点策略还使用主键。"""
        return self.get_shard_id(key)

    def get_candidate_shard_ids(self, key: Any, primary_key: Any) -> List[str]:
        return [self.get_row_shard_id(key, primary_key)]

    def supports_colocation(self) -> bool:
        return True

    def matches_hash_layout(self, shard_ids: List[str]) -> bool:
        return False


class ICluster(ABC):
    """[成员 A 实现，成员 B 调用] 分布式分片集群总入口"""

    @abstractmethod
    def create_table(self, table: str, shard_key: str) -> None:
        """注册一张表及其分片键（如 users 按 user_id 分片）"""

    @abstractmethod
    def get_shard_key(self, table: str) -> str:
        """获取某张表的分片键名称"""

    @abstractmethod
    def insert(self, table: str, row: Row) -> str:
        """按表的 shard_key 自动路由并插入一行，返回落入的 shard_id"""

    @abstractmethod
    def get_nodes(self) -> List[IShardNode]:
        """获取当前集群所有分片节点"""

    @abstractmethod
    def get_partitioner(self) -> IPartitioner:
        """获取当前使用的分片策略对象"""

    @abstractmethod
    def total_rows(self, table: str) -> int:
        """返回某张表在全集群的总行数"""

    def query_guard(self):
        """实现可提供查询期间的路由锁；默认供无并发的接口实现使用。"""
        return nullcontext()
