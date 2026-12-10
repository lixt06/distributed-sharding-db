"""
common/data_gen.py
确定性测试数据生成器（使用固定随机种子，确保每次实验 100% 可复现）。
生成经典的电商两张表：
  - users(user_id, name, region, vip_level)
  - orders(order_id, user_id, amount, status)
"""

import random
from typing import List, Tuple

from common.models import Row

REGIONS = ["east", "west", "north", "south"]
STATUSES = ["PAID", "PENDING", "CANCELLED"]


def generate_users(num_users: int = 1000, seed: int = 42) -> List[Row]:
    """生成均匀分布的用户表数据"""
    rng = random.Random(seed)
    users: List[Row] = []
    for uid in range(1, num_users + 1):
        users.append({
            "user_id": uid,
            "name": f"user_{uid:05d}",
            "region": rng.choice(REGIONS),
            "vip_level": rng.randint(1, 5),
        })
    return users


def generate_orders(
    num_orders: int = 10000,
    num_users: int = 1000,
    seed: int = 42,
    hot_ratio: float = 0.0,
    hot_user_ids: Tuple[int, ...] = (1, 2),
) -> List[Row]:
    """
    生成订单表数据。
    - hot_ratio = 0.0：完全均匀分布（用于常规读写、再分片、JOIN 实验）
    - hot_ratio = 0.8：80% 的订单集中在 hot_user_ids 上（用于 Exp-2 热点倾斜破坏实验）
    """
    rng = random.Random(seed + 1)
    orders: List[Row] = []
    for oid in range(1, num_orders + 1):
        if hot_ratio > 0.0 and rng.random() < hot_ratio:
            uid = rng.choice(hot_user_ids)
        else:
            uid = rng.randint(1, num_users)
        orders.append({
            "order_id": oid,
            "user_id": uid,
            "amount": round(rng.uniform(10.0, 2000.0), 2),
            "status": rng.choices(STATUSES, weights=[0.7, 0.2, 0.1], k=1)[0],
        })
    return orders
