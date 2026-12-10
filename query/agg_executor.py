"""
query/agg_executor.py [成员 B 负责]
分布式两阶段部分聚合执行器：
  - 阶段 1（下推）：每个分片本地调用 node.local_aggregate() 算出局部汇总（SUM/COUNT/MIN/MAX/AVG）
  - 阶段 2（汇总）：协调者只接收各分片发回的极小中间结果并合并为最终答案
"""

from typing import Any, Dict, Optional, Tuple

from common.interfaces import ICluster
from common.models import Predicate, TransferMetrics
from common.query_guard import query_locked


class AggregateExecutor:
    """分布式两阶段部分聚合执行器"""

    @query_locked
    def execute_aggregate(
        self,
        cluster: ICluster,
        table: str,
        agg_op: str,  # "COUNT" | "SUM" | "MIN" | "MAX" | "AVG"
        column: Optional[str] = None,
        group_by: Optional[str] = None,
        predicate: Optional[Predicate] = None,
    ) -> Tuple[Dict[Any, Any], TransferMetrics]:
        """执行部分聚合 + 全局汇总，返回 (最终聚合结果字典, TransferMetrics)"""
        op = agg_op.upper()
        if op not in ("COUNT", "SUM", "MIN", "MAX", "AVG"):
            raise ValueError(f"不支持的聚合操作: {agg_op}")

        metrics = TransferMetrics()
        # 阶段 1：收集每个分片本地的部分聚合结果
        partials = [
            node.local_aggregate(
                table=table,
                agg_op=op,
                column=column,
                group_by=group_by,
                predicate=predicate,
                metrics=metrics,
            )
            for node in cluster.get_nodes()
        ]

        # 阶段 2：协调者按分组键全局合并
        merged: Dict[Any, Any] = {}
        for part in partials:
            for gkey, val in part.items():
                if gkey not in merged or merged[gkey] is None:
                    merged[gkey] = val
                elif val is None:
                    continue
                elif op in ("COUNT", "SUM"):
                    merged[gkey] += val
                elif op == "MIN":
                    merged[gkey] = min(merged[gkey], val)
                elif op == "MAX":
                    merged[gkey] = max(merged[gkey], val)
                elif op == "AVG":
                    # val 是 (local_sum, local_count)
                    prev_sum, prev_cnt = merged[gkey]
                    cur_sum, cur_cnt = val
                    merged[gkey] = (prev_sum + cur_sum, prev_cnt + cur_cnt)

        # 对 AVG 和浮点 SUM 做最终计算与四舍五入，便于和 SQLite 对拍
        final_result: Dict[Any, Any] = {}
        for gkey, val in merged.items():
            if val is None:
                final_result[gkey] = None
            elif op == "AVG":
                total_sum, total_cnt = val
                final_result[gkey] = round(total_sum / total_cnt, 4) if total_cnt > 0 else None
            elif op == "SUM" and isinstance(val, float):
                final_result[gkey] = round(val, 4)
            else:
                final_result[gkey] = val

        return final_result, metrics
