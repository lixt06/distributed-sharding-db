"""在集群提供的查询上下文中执行，固定单次查询的路由与数据视图。"""

from functools import wraps


def query_locked(method):
    @wraps(method)
    def guarded(self, cluster, *args, **kwargs):
        with cluster.query_guard():
            return method(self, cluster, *args, **kwargs)
    return guarded
