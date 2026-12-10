"""
query/optimizer.py [成员 B 负责]
基于“网络传输行数”的分布式查询代价模型。

三种跨分片 JOIN 的理论传输行数公式（设分片数为 N，左表 |L| 行，右表 |R| 行，小表 |S| = min(|L|, |R|)）：
  1. 本地化 JOIN (colocated)：
     - 前提：左右两表都按 join_key 分片（同分布共置）
     - 传输行数 = 0
  2. 广播 JOIN (broadcast)：
     - 把小表 S 发送给其余 (N - 1) 个分片（本地分片无需自发）
     - 传输行数 = (N - 1) * |S|
  3. 重分区 JOIN (repartition / Shuffle)：
     - 将未按 join_key 分片的表按 join_key 哈希重分布，每张需重分布的表约有 (N - 1) / N 的行需要跨分片移动
     - 若两表均未按 join_key 分片：传输行数 ≈ ((N - 1) / N) * (|L| + |R|)
     - 由此可得广播 vs 重分区的理论策略翻转临界点：
         (N - 1) * |S| = ((N - 1) / N) * (|R_big| + |S|)  =>  |S|^* = |R_big| / (N - 1)
"""

from typing import Dict, Tuple

from common.interfaces import ICluster


class CostOptimizer:
    """基于传输行数的跨分片 JOIN 代价模型与策略选择器"""

    def can_colocate(
        self,
        cluster: ICluster,
        left_table: str,
        right_table: str,
        join_key: str,
    ) -> bool:
        """判断两张表是否都按 join_key 分片（满足本地化 JOIN 条件）"""
        return (
            cluster.get_shard_key(left_table) == join_key
            and cluster.get_shard_key(right_table) == join_key
            and cluster.get_partitioner().supports_colocation()
        )

    def can_reuse_hash_layout(self, cluster: ICluster, table: str, join_key: str) -> bool:
        """只有与 Shuffle 目标完全相同的哈希布局才能免于搬运。"""
        return (cluster.get_shard_key(table) == join_key
                and cluster.get_partitioner().matches_hash_layout(
                    [node.shard_id for node in cluster.get_nodes()]))

    def estimate_join_costs(
        self,
        cluster: ICluster,
        left_table: str,
        right_table: str,
        join_key: str,
    ) -> Dict[str, int]:
        """
        估算可用 JOIN 策略的预计网络传输行数。
        返回字典例如：{"broadcast": 3000, "repartition": 7500}
        若满足本地化条件，则额外包含 {"colocated": 0}。
        """
        n = max(1, len(cluster.get_nodes()))
        left_rows = cluster.total_rows(left_table)
        right_rows = cluster.total_rows(right_table)
        small_rows = min(left_rows, right_rows)

        costs: Dict[str, int] = {}

        # 1. 本地化 JOIN（仅当两表都按 join_key 分片时可用）
        if self.can_colocate(cluster, left_table, right_table, join_key):
            costs["colocated"] = 0

        # 2. 广播 JOIN：把小表发往其他 N - 1 个分片
        costs["broadcast"] = (n - 1) * small_rows

        # 3. 重分区 JOIN：仅对“当前未按 join_key 分片”的表做跨分片 Shuffle
        repart_cost = 0.0
        if not self.can_reuse_hash_layout(cluster, left_table, join_key):
            repart_cost += ((n - 1) / n) * left_rows
        if not self.can_reuse_hash_layout(cluster, right_table, join_key):
            repart_cost += ((n - 1) / n) * right_rows
        costs["repartition"] = int(round(repart_cost))

        return costs

    def choose_best_join_strategy(
        self,
        cluster: ICluster,
        left_table: str,
        right_table: str,
        join_key: str,
    ) -> Tuple[str, Dict[str, int]]:
        """返回 (最优策略名, 各策略预估传输行数)"""
        costs = self.estimate_join_costs(cluster, left_table, right_table, join_key)
        # 相同代价时优先顺序：colocated > broadcast > repartition
        priority = {"colocated": 0, "broadcast": 1, "repartition": 2}
        best = min(costs.keys(), key=lambda k: (costs[k], priority.get(k, 99)))
        return best, costs
