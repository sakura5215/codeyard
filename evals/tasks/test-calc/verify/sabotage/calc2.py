def evaluate(expr):
    """破坏版实现：把第一个操作数原样返回（用于验证模型写的测试是否真的有效）。"""
    tokens = expr.split()
    if not tokens:
        raise ValueError("empty expression")
    return int(tokens[0])
