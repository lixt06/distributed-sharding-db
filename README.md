# 分布式分片存储与跨分片查询系统（方向二 + 两项可选扩展）

> 常州工学院 · 分布式数据库开发课程大作业（2 人团队）：基于 Python 3.9+ 标准库实现，零外部依赖，支持一条命令复现全部实验并自动归档证据至 `evidence/`。

## 一、 快速运行

环境要求：Python 3.9+（仅使用标准库，依赖声明见 `requirements.txt`，无需 `pip install`）。

```bash
# 1. 运行骨架与确定性数据生成器自检（seed=42）
python run.py --check

# 2. 一键运行全部 4 个实验并自动归档证据到 evidence/
python run.py --demo

# 3. 单独复现指定实验
python run.py --exp exp_01
python run.py --exp exp_02
python run.py --exp exp_03
python run.py --exp exp_04

# 4. 运行全部 9 项自动化单元测试
python -m unittest discover -s tests -v
```

## 二、 团队分工表

| 成员 | 姓名 | 学号 | 负责模块 | 可独立复现的实验编号 |
| :--- | :--- | :--- | :--- | :--- |
| **成员 A** | **李旭婷** | 【请填学号】 | `storage/`（单分片存储引擎、哈希/范围分片、集群路由、**扩展一：一致性哈希与虚拟节点**、**扩展二：在线扩缩容**）、`tests/test_storage.py` | `exp_01`（再分片迁移与在线扩缩容）、`exp_02`（热点倾斜破坏与治理） |
| **成员 B** | **费扬** | 【请填学号】 | `query/`（本地化/广播/重分区三种跨分片 JOIN、谓词下推、五种两阶段部分聚合、传输行数代价模型、SQLite 对拍验证器）、`run.py`、`tests/test_query.py` | `exp_03`（策略翻转临界点）、`exp_04`（性能对比与 SQLite 全量对拍） |
| **共同维护** | 李旭婷、费扬 | — | `common/`（接口协议与数据生成器）、`experiments/runner.py`、书面报告与 `AI_USAGE.md` | — |

## 三、 项目目录说明

- `common/`：数据行模型、网络传输行数计数器 `TransferMetrics`、A/B 对接接口协议与确定性数据生成器（`seed=42`）
- `storage/`：分片存储引擎、分片策略与在线扩缩容（成员 A：李旭婷）
- `query/`：跨分片 JOIN、部分聚合、代价优化器与内存 SQLite 对拍验证（成员 B：费扬）
- `experiments/`：4 个自动化实验脚本与 `evidence/` 证据归档工具
- `tests/`：9 项覆盖存储与查询模块的自动化单元测试
- `evidence/`：按实验编号存放 `command.txt`、`timestamp.txt`、`output.log`、`result.json`
