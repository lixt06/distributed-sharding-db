"""
storage/partitioner.py [成员 A 负责]
分片策略模块：
  1. HashPartitioner          : 稳定哈希取模分片（必做）
  2. RangePartitioner         : 区间范围分片（必做）
  3. ConsistentHashPartitioner: 一致性哈希 + 虚拟节点（可选扩展 1）
  4. SaltedHashPartitioner    : 热点 key 加盐打散策略（用于 Exp-2 热点治理）
"""

import bisect
import hashlib
from typing import Any, Dict, List, Optional, Set, Tuple

from common.interfaces import IPartitioner


def stable_hash(value: Any) -> int:
    """
    使用 MD5 生成跨进程完全一致的稳定整数哈希值。
    （注意：Python 内置的 hash() 每次启动进程都会随机化，不能用于分布式路由！）
    """
    digest = hashlib.md5(str(value).encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=False)


class HashPartitioner(IPartitioner):
    """基于稳定哈希取模的分片策略：stable_hash(key) % N"""

    def __init__(self, shard_ids: List[str]) -> None:
        if not shard_ids:
            raise ValueError("shard_ids 不能为空")
        self._shard_ids = list(shard_ids)

    def get_shard_id(self, key: Any) -> str:
        idx = stable_hash(key) % len(self._shard_ids)
        return self._shard_ids[idx]

    def get_all_shard_ids(self) -> List[str]:
        return list(self._shard_ids)

    def matches_hash_layout(self, shard_ids: List[str]) -> bool:
        return self._shard_ids == shard_ids


class RangePartitioner(IPartitioner):
    """
    基于左闭右开区间 [low, high) 的范围分片策略。
    示例：ranges = [(0, 1000, 'shard_0'), (1000, 2000, 'shard_1'), (2000, 10000, 'shard_2')]
    若 key 超出最大上界，兜底路由到最后一个分片；低于最小下界，路由到第一个分片。
    """

    def __init__(self, ranges: List[Tuple[Any, Any, str]]) -> None:
        if not ranges:
            raise ValueError("ranges 不能为空")
        self._ranges = sorted(ranges, key=lambda x: x[0])

    def get_shard_id(self, key: Any) -> str:
        for low, high, shard_id in self._ranges:
            if low <= key < high:
                return shard_id
        if key < self._ranges[0][0]:
            return self._ranges[0][2]
        return self._ranges[-1][2]

    def get_all_shard_ids(self) -> List[str]:
        seen: List[str] = []
        for _, _, sid in self._ranges:
            if sid not in seen:
                seen.append(sid)
        return seen


class ConsistentHashPartitioner(IPartitioner):
    """
    [可选扩展 1] 一致性哈希环 + 虚拟节点。
    原理：
      - 每个物理分片在 [0, 2^64) 哈希环上映射出 virtual_nodes 个虚拟节点；
      - 路由 key 时计算其哈希值，在排序好的环上用二分查找（bisect_left）找到顺时针最近的虚拟节点；
      - 扩容/缩容时，只影响相邻区间约 1/N 的数据，大幅低于普通哈希的 (N-1)/N。
    """

    def __init__(self, shard_ids: List[str], virtual_nodes: int = 100) -> None:
        if not shard_ids:
            raise ValueError("shard_ids 不能为空")
        if virtual_nodes <= 0:
            raise ValueError("virtual_nodes 必须大于 0")
        self.virtual_nodes = virtual_nodes
        self._shard_ids: List[str] = []
        self._ring_keys: List[int] = []               # 有序的虚拟节点哈希值列表
        self._ring_map: Dict[int, str] = {}           # 虚拟节点哈希值 -> 真实 shard_id

        for sid in shard_ids:
            self.add_shard(sid)

    def add_shard(self, shard_id: str) -> None:
        """向哈希环动态添加一个物理分片及其全部虚拟节点"""
        if shard_id in self._shard_ids:
            return
        self._shard_ids.append(shard_id)
        for v in range(self.virtual_nodes):
            vnode_hash = stable_hash(f"{shard_id}#vn{v}")
            # 极小概率哈希碰撞时线性探测 +1
            while vnode_hash in self._ring_map:
                vnode_hash += 1
            bisect.insort(self._ring_keys, vnode_hash)
            self._ring_map[vnode_hash] = shard_id

    def remove_shard(self, shard_id: str) -> None:
        """从哈希环动态移除一个物理分片及其全部虚拟节点"""
        if shard_id not in self._shard_ids:
            return
        if len(self._shard_ids) <= 1:
            raise ValueError("至少需要保留 1 个分片节点")
        self._shard_ids.remove(shard_id)
        to_remove = [h for h, sid in self._ring_map.items() if sid == shard_id]
        for h in to_remove:
            del self._ring_map[h]
        self._ring_keys = sorted(self._ring_map.keys())

    def get_shard_id(self, key: Any) -> str:
        h = stable_hash(key)
        idx = bisect.bisect_left(self._ring_keys, h)
        if idx == len(self._ring_keys):
            idx = 0  # 绕回环的起点
        return self._ring_map[self._ring_keys[idx]]

    def get_all_shard_ids(self) -> List[str]:
        return list(self._shard_ids)

    def ring_size(self) -> int:
        return len(self._ring_keys)


class SaltedHashPartitioner(IPartitioner):
    """
    [热点治理方案] 热点 key 加盐打散分片策略：
    - 对普通 key：按基础分片策略正常路由；
    - 对已知热点 key：以 (分片键, 主键) 的稳定哈希确定落点。
      同一记录重复写入、读取、删除的目标一致，不依赖调用顺序。
    """

    def __init__(
        self,
        base_partitioner: IPartitioner,
        hot_keys: Optional[Set[Any]] = None,
    ) -> None:
        self._base = base_partitioner
        self._hot_keys: Set[Any] = set(hot_keys or [])

    def mark_hot_key(self, key: Any) -> None:
        self._hot_keys.add(key)

    def get_shard_id(self, key: Any) -> str:
        """仅有分片键时返回稳定基础落点，不推进任何计数器。"""
        return self._base.get_shard_id(key)

    def get_row_shard_id(self, key: Any, primary_key: Any) -> str:
        if key in self._hot_keys:
            shards = self._base.get_all_shard_ids()
            return shards[stable_hash((key, primary_key)) % len(shards)]
        return self._base.get_shard_id(key)

    def get_candidate_shard_ids(self, key: Any, primary_key: Any) -> List[str]:
        # 允许 mark_hot_key 后读取、更新和删除尚未重新分布的旧记录。
        if key in self._hot_keys:
            target = self.get_row_shard_id(key, primary_key)
            return [target] + [sid for sid in self.get_all_shard_ids() if sid != target]
        return [self.get_row_shard_id(key, primary_key)]

    def supports_colocation(self) -> bool:
        return False

    def get_all_shard_ids(self) -> List[str]:
        return self._base.get_all_shard_ids()
