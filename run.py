"""
run.py [一键启动入口]
满足作业硬要求一（可运行）：提供一条命令启动并复现。
用法：
  python run.py --check          # 检查项目骨架与数据生成器是否正常
  python run.py --demo           # 运行全部测量、故障与边界实验
  python run.py --exp exp_01     # 单独运行某个实验并归档到 evidence/
"""

import argparse
import sys

from common.data_gen import generate_orders, generate_users
from experiments import exp01_reshard, exp02_hotspot, exp03_join_flip, exp04_query_bench
from experiments import exp05_shard_failure, exp06_migration_failure, exp07_query_boundaries
from experiments.runner import run_and_record

EXPERIMENTS = {
    "exp_01": ("python run.py --exp exp_01", exp01_reshard.run),
    "exp_02": ("python run.py --exp exp_02", exp02_hotspot.run),
    "exp_03": ("python run.py --exp exp_03", exp03_join_flip.run),
    "exp_04": ("python run.py --exp exp_04", exp04_query_bench.run),
    "exp_05": ("python run.py --exp exp_05", exp05_shard_failure.run),
    "exp_06": ("python run.py --exp exp_06", exp06_migration_failure.run),
    "exp_07": ("python run.py --exp exp_07", exp07_query_boundaries.run),
}


def run_check() -> None:
    """自检：验证项目导入路径和数据生成器正常工作"""
    users = generate_users(num_users=100, seed=42)
    orders = generate_orders(num_orders=500, num_users=100, seed=42)
    hot_orders = generate_orders(num_orders=500, num_users=100, seed=42, hot_ratio=0.8)
    hot_count = sum(1 for o in hot_orders if o["user_id"] in (1, 2))
    print("=== 项目骨架自检通过 ===")
    print(f"Python 版本: {sys.version.split()[0]}")
    print(f"生成示例数据: users={len(users)} 行, orders={len(orders)} 行")
    print(f"热点数据校验: 热点用户(1,2)订单占比 = {hot_count}/{len(hot_orders)} ({hot_count/len(hot_orders):.1%})")
    print("示例 user 行:", users[0])
    print("示例 order 行:", orders[0])


def main() -> None:
    parser = argparse.ArgumentParser(description="分布式分片存储与跨分片查询实验系统")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--check", action="store_true", help="运行骨架与数据生成器自检")
    modes.add_argument("--demo", action="store_true", help="一键运行全部实验并归档证据")
    modes.add_argument("--exp", choices=list(EXPERIMENTS.keys()), help="单独运行指定实验")
    args = parser.parse_args()

    if args.check:
        run_check()
    elif args.exp:
        cmd, fn = EXPERIMENTS[args.exp]
        run_and_record(args.exp, cmd, fn)
    elif args.demo:
        for exp_id, (cmd, fn) in EXPERIMENTS.items():
            print(f"\n>>> Running {exp_id} ...")
            run_and_record(exp_id, cmd, fn)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
