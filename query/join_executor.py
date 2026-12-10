"""
query/join_executor.py [成员 B 负责]
跨分片等值 JOIN 执行器，完整实现三种策略：
  1. colocated   : 本地化 JOIN（零跨分片传输，直接在各分片本地完成 Hash Join）
  2. broadcast   : 广播 JOIN（把小表广播复制到其余 N-1 个分片，在各分片本地与大表拼接）
  3. repartition : 重分区 JOIN（按 join_key 哈希重分布到 N 个分片后再本地拼接）

同时支持 pushdown=True/False 开关，方便在 Exp-04 中量化“谓词下推”节省的网络传输行数。
"""

from typing import Dict, List, Optional, Tuple

from common.interfaces import ICluster, IShardNode
from common.models import Predicate, Row, TransferMetrics
from common.query_guard import query_locked
from query.optimizer import CostOptimizer
from storage.partitioner import stable_hash


def _merge_rows(left: Row, right: Row, join_key: str) -> Row:
    conflicts = (left.keys() & right.keys()) - {join_key}
    if conflicts:
        raise ValueError(f"JOIN 存在同名非连接列 {sorted(conflicts)}，请先添加表名前缀")
    return {**left, **right}


def _local_hash_join(left_rows: List[Row], right_rows: List[Row], join_key: str) -> List[Row]:
    """单分片本地 Hash Join，含结果输出的复杂度为 O(|L| + |R| + |结果|)。"""
    if not left_rows or not right_rows:
        return []

    # 用较小的那一侧建哈希表
    if len(left_rows) <= len(right_rows):
        index: Dict[object, List[Row]] = {}
        for lrow in left_rows:
            if lrow[join_key] is None:
                continue
            index.setdefault(lrow[join_key], []).append(lrow)
        joined: List[Row] = []
        for rrow in right_rows:
            matches = index.get(rrow[join_key])
            if matches:
                for lrow in matches:
                    joined.append(_merge_rows(lrow, rrow, join_key))
        return joined
    else:
        index = {}
        for rrow in right_rows:
            if rrow[join_key] is None:
                continue
            index.setdefault(rrow[join_key], []).append(rrow)
        joined = []
        for lrow in left_rows:
            matches = index.get(lrow[join_key])
            if matches:
                for rrow in matches:
                    joined.append(_merge_rows(lrow, rrow, join_key))
        return joined


def _scan_with_optional_pushdown(
    node: IShardNode,
    table: str,
    predicate: Optional[Predicate],
    pushdown: bool,
) -> Tuple[List[Row], int]:
    """
    从单个分片读取数据：
      - pushdown=True  : 在分片本地先过滤，返回 (过滤后的行, 准备传出的行数)
      - pushdown=False : 先拉取全量行再在外部过滤（模拟无谓词下推，传出成本为全量行数）
    """
    if pushdown:
        rows = node.scan(table, predicate=predicate, metrics=None)
        return rows, len(rows)
    else:
        raw_rows = node.scan(table, predicate=None, metrics=None)
        raw_count = len(raw_rows)
        if predicate is not None:
            filtered = [r for r in raw_rows if predicate(r)]
            return filtered, raw_count
        return raw_rows, raw_count


class JoinExecutor:
    """跨分片 JOIN 执行器"""

    def __init__(self, optimizer: Optional[CostOptimizer] = None) -> None:
        self.optimizer = optimizer or CostOptimizer()

    @query_locked
    def execute_join(
        self,
        cluster: ICluster,
        left_table: str,
        right_table: str,
        join_key: str,
        strategy: str = "auto",  # "auto" | "colocated" | "broadcast" | "repartition"
        left_predicate: Optional[Predicate] = None,
        right_predicate: Optional[Predicate] = None,
        pushdown: bool = True,
    ) -> Tuple[List[Row], TransferMetrics, str]:
        """
        执行跨分片 JOIN，返回：
          (结果行列表, 实际网络传输统计 TransferMetrics, 实际采用的策略名)
        """
        if strategy == "auto":
            chosen, _ = self.optimizer.choose_best_join_strategy(
                cluster, left_table, right_table, join_key
            )
        else:
            chosen = strategy

        if chosen == "colocated":
            if not self.optimizer.can_colocate(cluster, left_table, right_table, join_key):
                raise ValueError(
                    f"表 {left_table} 与 {right_table} 未按 {join_key} 共置分片，无法执行 colocated JOIN"
                )
            rows, metrics = self._exec_colocated(
                cluster, left_table, right_table, join_key, left_predicate, right_predicate, pushdown
            )
        elif chosen == "broadcast":
            rows, metrics = self._exec_broadcast(
                cluster, left_table, right_table, join_key, left_predicate, right_predicate, pushdown
            )
        elif chosen == "repartition":
            rows, metrics = self._exec_repartition(
                cluster, left_table, right_table, join_key, left_predicate, right_predicate, pushdown
            )
        else:
            raise ValueError(f"未知 JOIN 策略: {chosen}")

        return rows, metrics, chosen

    def _exec_colocated(
        self,
        cluster: ICluster,
        left_table: str,
        right_table: str,
        join_key: str,
        left_predicate: Optional[Predicate],
        right_predicate: Optional[Predicate],
        pushdown: bool,
    ) -> Tuple[List[Row], TransferMetrics]:
        """本地化 JOIN：相同 join_key 已经在同一个分片，无需跨分片传输输入表"""
        metrics = TransferMetrics()
        results: List[Row] = []
        for node in cluster.get_nodes():
            l_rows, _ = _scan_with_optional_pushdown(node, left_table, left_predicate, pushdown)
            r_rows, _ = _scan_with_optional_pushdown(node, right_table, right_predicate, pushdown)
            results.extend(_local_hash_join(l_rows, r_rows, join_key))
        return results, metrics

    def _exec_broadcast(
        self,
        cluster: ICluster,
        left_table: str,
        right_table: str,
        join_key: str,
        left_predicate: Optional[Predicate],
        right_predicate: Optional[Predicate],
        pushdown: bool,
    ) -> Tuple[List[Row], TransferMetrics]:
        """广播 JOIN：自动挑行数更小的那张表广播到其余 (N - 1) 个分片"""
        metrics = TransferMetrics()
        nodes = cluster.get_nodes()
        n = len(nodes)

        left_is_small = cluster.total_rows(left_table) <= cluster.total_rows(right_table)
        small_table = left_table if left_is_small else right_table
        small_pred = left_predicate if left_is_small else right_predicate

        # 1. 各分片读出小表并广播到其他 N - 1 个分片
        broadcast_small_rows: List[Row] = []
        for node in nodes:
            part_rows, transfer_cnt = _scan_with_optional_pushdown(
                node, small_table, small_pred, pushdown
            )
            broadcast_small_rows.extend(part_rows)
            if n > 1 and transfer_cnt > 0:
                metrics.record(node.shard_id, transfer_cnt * (n - 1))

        # 2. 每个分片本地扫描大表，与广播过来的完整小表做 Hash Join
        results: List[Row] = []
        for node in nodes:
            if left_is_small:
                r_rows, _ = _scan_with_optional_pushdown(node, right_table, right_predicate, pushdown)
                results.extend(_local_hash_join(broadcast_small_rows, r_rows, join_key))
            else:
                l_rows, _ = _scan_with_optional_pushdown(node, left_table, left_predicate, pushdown)
                results.extend(_local_hash_join(l_rows, broadcast_small_rows, join_key))
        return results, metrics

    def _exec_repartition(
        self,
        cluster: ICluster,
        left_table: str,
        right_table: str,
        join_key: str,
        left_predicate: Optional[Predicate],
        right_predicate: Optional[Predicate],
        pushdown: bool,
    ) -> Tuple[List[Row], TransferMetrics]:
        """重分区（Shuffle）JOIN：把两表按 join_key 哈希重分布到 N 个目标分片，再本地拼接"""
        metrics = TransferMetrics()
        nodes = cluster.get_nodes()
        shard_ids = [node.shard_id for node in nodes]
        n = len(shard_ids)

        left_buckets: Dict[str, List[Row]] = {sid: [] for sid in shard_ids}
        right_buckets: Dict[str, List[Row]] = {sid: [] for sid in shard_ids}

        def _shuffle_table(
            table: str,
            predicate: Optional[Predicate],
            target_buckets: Dict[str, List[Row]],
        ) -> None:
            already_sharded = self.optimizer.can_reuse_hash_layout(cluster, table, join_key)
            for node in nodes:
                # 不下推时，所有输入行先参与路由计数，再在目标端过滤。
                rows = node.scan(table, predicate=predicate if pushdown else None)
                if already_sharded:
                    # 已经按 join_key 分片的表，如果直接复用相同分布可留在本地
                    target_buckets[node.shard_id].extend(
                        r for r in rows if pushdown or predicate is None or predicate(r))
                    continue

                remote_sent = 0
                for r in rows:
                    dst_sid = shard_ids[stable_hash(r[join_key]) % n]
                    if pushdown or predicate is None or predicate(r):
                        target_buckets[dst_sid].append(r)
                    if dst_sid != node.shard_id:
                        remote_sent += 1

                if remote_sent > 0:
                    metrics.record(node.shard_id, remote_sent)

        _shuffle_table(left_table, left_predicate, left_buckets)
        _shuffle_table(right_table, right_predicate, right_buckets)

        # 在每个目标分片本地完成 Hash Join
        results: List[Row] = []
        for sid in shard_ids:
            results.extend(_local_hash_join(left_buckets[sid], right_buckets[sid], join_key))
        return results, metrics
