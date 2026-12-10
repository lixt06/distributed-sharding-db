"""故障与合法空结果使用不同语义。"""


class ShardUnavailableError(ConnectionError):
    """路由配置中的分片缺失或不可用，操作不能返回部分结果。"""
