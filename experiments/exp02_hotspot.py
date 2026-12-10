"""
experiments/exp02_hotspot.py [成员 A 负责]
实验二：热点倾斜破坏实验与治理复测（对应硬要求二：主动注入故障/异常）

故障注入方式：
  构造 20,000 条订单，其中 80%（约 16,000 条）集中砸向单个超级大客户 user_id=1。

观测项与判定标准：
  - 治理前（破坏状态）：单分片负载倾斜比 skew_ratio > 3.0，热点分片扫描耗时形成明显长尾；
  - 治理后（启用热点识别 + SaltedHashPartitioner 加盐打散）：
    1. 自动识别出热点 key (user_id=1)；
    2. 复测倾斜比 skew_ratio 降至 < 1.15；
    3. 最大单分片行数相比治理前下降 > 65%，且全集群总行数 20,000 一条不丢。
"""

import time
from collections import Counter
from typing import Any, Dict, Set

from common.data_gen import generate_orders
from storage.cluster import ShardedCluster
from storage.partitioner import HashPartitioner, SaltedHashPartitioner


def _detect_hot_keys(rows: list, key_col: str, threshold_ratio: float = 0.2) -> Set[Any]:
    """自动热点探测器：统计各 key 占比，超过阈值（如 20%）自动判定为热点 key"""
    total = len(rows)
    if total == 0:
        return set()
    counts = Counter(r[key_col] for r in rows)
    return {k for k, cnt in counts.items() if cnt / total >= threshold_ratio}


def _measure_max_shard_scan_ms(cluster: ShardedCluster, table: str, repeats: int = 20) -> Dict[str, float]:
    """测量每个分片全表扫描的平均耗时（ms），用于观测单分片长尾延迟"""
    latencies: Dict[str, float] = {}
    for node in cluster.get_nodes():
        t0 = time.perf_counter()
        for _ in range(repeats):
            node.scan(table, predicate=lambda r: r["status"] == "PAID")
        latencies[node.shard_id] = round(((time.perf_counter() - t0) / repeats) * 1000, 3)
    return latencies


def run() -> Dict[str, Any]:
    num_orders = 20000
    shards = ["shard_0", "shard_1", "shard_2", "shard_3"]
    hot_orders = generate_orders(
        num_orders=num_orders, num_users=500, seed=42, hot_ratio=0.8, hot_user_ids=(1,)
    )

    print("=" * 68)
    print("Exp-02: 热点倾斜破坏实验与加盐治理复测 (hot_ratio=80%, user_id=1)")
    print("=" * 68)
    print(f"数据集规模: orders = {num_orders} 行, 分片数 N = {len(shards)}")

    # --- 阶段 1: 注入热点故障（未治理） ---
    c_raw = ShardedCluster(HashPartitioner(shards))
    c_raw.create_table("orders", shard_key="user_id", primary_key="order_id")
    c_raw.batch_insert("orders", hot_orders)

    dist_raw = c_raw.shard_distribution("orders")
    skew_raw = c_raw.skew_ratio("orders")
    max_rows_raw = max(dist_raw.values())
    lat_raw = _measure_max_shard_scan_ms(c_raw, "orders")
    max_lat_raw = max(lat_raw.values())

    print("\n[阶段 1 - 破坏注入（治理前）]")
    print(f"  各分片行数分布: {dist_raw}")
    print(f"  最大单分片行数: {max_rows_raw} / {num_orders} ({max_rows_raw / num_orders:.1%})")
    print(f"  负载倾斜比 (max/avg): {skew_raw:.3f}")
    print(f"  各分片扫描耗时 (ms):  {lat_raw} | 最慢长尾 = {max_lat_raw:.3f} ms")

    # --- 阶段 2: 自动热点探测 + SaltedHashPartitioner 加盐治理 ---
    detected_hots = _detect_hot_keys(hot_orders, key_col="user_id", threshold_ratio=0.2)
    salted_part = SaltedHashPartitioner(HashPartitioner(shards), hot_keys=detected_hots)

    c_fixed = ShardedCluster(salted_part)
    c_fixed.create_table("orders", shard_key="user_id", primary_key="order_id")
    c_fixed.batch_insert("orders", hot_orders)

    dist_fixed = c_fixed.shard_distribution("orders")
    skew_fixed = c_fixed.skew_ratio("orders")
    max_rows_fixed = max(dist_fixed.values())
    lat_fixed = _measure_max_shard_scan_ms(c_fixed, "orders")
    max_lat_fixed = max(lat_fixed.values())
    reduction_ratio = round((max_rows_raw - max_rows_fixed) / max_rows_raw, 4)

    print("\n[阶段 2 - 热点加盐治理（复测）]")
    print(f"  自动探测到的热点 key: {sorted(detected_hots)}")
    print(f"  各分片行数分布: {dist_fixed}")
    print(f"  最大单分片行数: {max_rows_fixed} / {num_orders} ({max_rows_fixed / num_orders:.1%})")
    print(f"  负载倾斜比 (max/avg): {skew_fixed:.3f}")
    print(f"  各分片扫描耗时 (ms):  {lat_fixed} | 最慢长尾 = {max_lat_fixed:.3f} ms")
    print(f"  单分片峰值负载下降幅度: {reduction_ratio:.2%}")

    # --- 验收判定 ---
    fault_reproduced = skew_raw > 3.0
    hot_detected = detected_hots == {1}
    mitigation_effective = skew_fixed < 1.15 and reduction_ratio > 0.65
    no_data_loss = c_fixed.total_rows("orders") == num_orders
    overall_pass = fault_reproduced and hot_detected and mitigation_effective and no_data_loss

    print(f"\n[判定结果] {'PASS' if overall_pass else 'FAIL'}")
    print(f"  - 成功复现热点打爆 (倾斜比 > 3.0):        {fault_reproduced} ({skew_raw:.3f})")
    print(f"  - 自动探测热点 key == {{1}}:               {hot_detected}")
    print(f"  - 治理后倾斜比 < 1.15 且峰值降幅 > 65%:   {mitigation_effective}")
    print(f"  - 总行数零丢失 (20000):                   {no_data_loss}")

    return {
        "exp_id": "exp_02",
        "dataset_rows": num_orders,
        "hot_ratio_injected": 0.8,
        "before_mitigation": {
            "distribution": dist_raw,
            "max_shard_rows": max_rows_raw,
            "skew_ratio": skew_raw,
            "scan_latency_ms": lat_raw,
            "max_tail_latency_ms": max_lat_raw,
        },
        "after_mitigation": {
            "detected_hot_keys": sorted(detected_hots),
            "distribution": dist_fixed,
            "max_shard_rows": max_rows_fixed,
            "skew_ratio": skew_fixed,
            "scan_latency_ms": lat_fixed,
            "max_tail_latency_ms": max_lat_fixed,
            "peak_load_reduction_ratio": reduction_ratio,
        },
        "passed": overall_pass,
    }
