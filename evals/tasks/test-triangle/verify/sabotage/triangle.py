def classify(a, b, c):
    """破坏版实现：等边三角形被分成 scalene（用于验证模型写的测试是否真的有效）。"""
    if a <= 0 or b <= 0 or c <= 0:
        return "invalid"
    if a + b <= c or a + c <= b or b + c <= a:
        return "invalid"
    return "scalene"
