# AI 使用说明

本表记录项目开发、测试与文档核查中 AI 工具的使用情况。成员应能说明所提交内容，并按表中方式独立核验。

| 序号 | 工具与版本 | 使用环节 | 输入摘要 | 是否采纳 | 本人如何验证 | 对应提交内容 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | Antigravity AI | 需求拆解与工程脚手架设计 | 咨询 2 人组队方向选型、模块接口切分与确定性测试数据生成方案 | 采纳 | 两人核对方向二必做项与两项可选扩展清单，确定 `storage/` 与 `query/` 分工边界；运行 `python run.py --check` 验证 seed=42 数据生成可复现及热点占比为 80.0% | `common/`、`run.py`、`README.md` |
| 2 | Antigravity AI | 成员 A 存储与分片模块编码辅助 | 围绕 IShardNode / IPartitioner / ICluster 接口，生成哈希分片、范围分片、一致性哈希（虚拟节点）及在线扩缩容代码框架 | 部分采纳（核查边界） | 通读 `storage/` 代码，确认使用 MD5 稳定哈希替代随机 hash()；区分 orders 表的 shard_key 与 primary_key 防覆盖；运行 `tests/test_storage.py` 6 项单测全绿 | `storage/`、`tests/test_storage.py` |
| 3 | Antigravity AI | 成员 B 跨分片查询与 SQLite 对拍实现 | 依据传输行数代价模型，生成三种跨分片 JOIN、谓词下推、两阶段部分聚合及内存 SQLite 对拍代码 | 采纳 | 手工推导临界点公式 &#124;S&#124;^* = &#124;R&#124; / (N - 1) 与 AVG 两阶段 (sum, count) 逻辑；运行 `tests/test_query.py` 3 项单测，确认与 SQLite 逐行一致 | `query/`、`tests/test_query.py` |
| 4 | Antigravity AI | 实验脚本编写与证据归档 | 设计 exp01–exp04 测量与破坏实验脚本及 evidence/ 自动落盘工具 | 采纳 | 运行 `python run.py --demo` 全量复现，逐一核对 `evidence/exp_01`–`exp_04` 中迁移率（75.55% vs 24.94%）、倾斜比（3.386→1.012）、临界点 [3000, 3500] 与 SQLite 对拍结果 | `experiments/`、`evidence/` |
| 5 | Antigravity AI | 边界问题排查与报告初稿整理 | 进行边界审查、实测边界脚本与结构化初稿润色 | 部分采纳 | 在本地终端亲自运行空表、热点加盐 JOIN 与重名列边界测试，实测复现热点加盐后 colocated=200 vs broadcast=500 vs SQLite=500 及重名列覆盖，逐条校验报告数字与 evidence/ 对应关系 | `query/`、`tests/test_query.py`、`evidence/`（核查对象） |
| 6 | Codex | 代码审查、缺陷修复、回归测试与故障实验 | 用户要求修复路由不稳定、JOIN 漏行、故障返回残缺结果、迁移并发及 SQL 边界问题，并补齐方向二实验证据；明确不修改报告 | 部分采纳 | 人工审阅各模块代码改动及缺陷修复逻辑，在本地终端亲自重跑 unittest 回归测试与 exp_01–exp_07，逐项复核多种分片布局的 SQL 对拍一致性、节点故障期拒绝与恢复及三线程扩缩容结果，并核对 evidence/ 归档数据与失败传播行为 | `common/`、`storage/`、`query/`、`experiments/`、`tests/`、`run.py`、`README.md`、`evidence/` |
