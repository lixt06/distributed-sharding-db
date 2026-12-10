"""
query/sqlite_oracle.py [成员 B 负责]
单机 SQLite 对拍验证器（纯 Python 内置 sqlite3，零外部依赖）。
将完全一致的测试数据灌入内存 SQLite，执行标准 SQL 得出“标准答案”，
再与分布式 JOIN 和部分聚合的结果逐条核对，确保 100% 正确。
"""

import sqlite3
from typing import Any, Dict, List, Sequence, Tuple

from common.models import Row


class SQLiteOracle:
    """基于内存 SQLite 的标准答案裁判"""

    def __init__(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row

    def load_users_and_orders(self, users: List[Row], orders: List[Row]) -> None:
        """建表并灌入与分布式集群完全相同的 users 和 orders 数据"""
        cur = self.conn.cursor()
        cur.execute("DROP TABLE IF EXISTS users")
        cur.execute("DROP TABLE IF EXISTS orders")
        cur.execute(
            """
            CREATE TABLE users (
                user_id INTEGER PRIMARY KEY,
                name TEXT,
                region TEXT,
                vip_level INTEGER
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE orders (
                order_id INTEGER PRIMARY KEY,
                user_id INTEGER,
                amount REAL,
                status TEXT
            )
            """
        )
        cur.executemany(
            "INSERT INTO users (user_id, name, region, vip_level) VALUES (:user_id, :name, :region, :vip_level)",
            users,
        )
        cur.executemany(
            "INSERT INTO orders (order_id, user_id, amount, status) VALUES (:order_id, :user_id, :amount, :status)",
            orders,
        )
        self.conn.commit()

    def query(self, sql: str, params: Tuple[Any, ...] = ()) -> List[Row]:
        """执行标准 SQL 并以字典列表形式返回结果"""
        cur = self.conn.execute(sql, params)
        return [dict(row) for row in cur.fetchall()]

    @staticmethod
    def compare_join_results(
        dist_rows: List[Row],
        sql_rows: List[Row],
        compare_cols: Sequence[str],
    ) -> Tuple[bool, str]:
        """
        对比分布式 JOIN 与 SQLite 返回的行集合是否完全一致（忽略行顺序，兼容浮点误差）。
        """
        if len(dist_rows) != len(sql_rows):
            return False, f"行数不一致: 分布式={len(dist_rows)}, SQLite={len(sql_rows)}"

        def _normalize(rows: List[Row]) -> List[Tuple[Any, ...]]:
            norm = []
            for r in rows:
                tup = []
                for c in compare_cols:
                    v = r[c]
                    if isinstance(v, float):
                        v = round(v, 2)
                    tup.append(v)
                norm.append(tuple(tup))
            norm.sort()
            return norm

        n_dist = _normalize(dist_rows)
        n_sql = _normalize(sql_rows)
        if n_dist != n_sql:
            return False, "排序后存在不匹配的行内容"
        return True, f"完全一致（共 {len(dist_rows)} 行）"

    @staticmethod
    def compare_agg_results(
        dist_agg: Dict[Any, Any],
        sql_agg: Dict[Any, Any],
        tol: float = 1e-2,
    ) -> Tuple[bool, str]:
        """对比分布式聚合与 SQLite 聚合结果字典是否完全一致"""
        if set(dist_agg.keys()) != set(sql_agg.keys()):
            return False, f"分组键不一致: 分布式={set(dist_agg.keys())}, SQLite={set(sql_agg.keys())}"
        for k in dist_agg:
            v1, v2 = dist_agg[k], sql_agg[k]
            if isinstance(v1, (int, float)) and isinstance(v2, (int, float)):
                if abs(v1 - v2) > tol:
                    return False, f"分组 {k} 数值不一致: 分布式={v1}, SQLite={v2}"
            elif v1 != v2:
                return False, f"分组 {k} 值不一致: 分布式={v1}, SQLite={v2}"
        return True, f"完全一致（共 {len(dist_agg)} 个分组）"

    def close(self) -> None:
        self.conn.close()
