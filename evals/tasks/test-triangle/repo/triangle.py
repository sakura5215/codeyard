def classify(a, b, c):
    """按三条边分类三角形。

    任一边非正数、或两边之和不大于第三边时，不是三角形（invalid）；
    否则三边相等 equilateral，恰两边相等 isosceles，互不相等 scalene。
    """
    if a <= 0 or b <= 0 or c <= 0:
        return "invalid"
    if a + b <= c or a + c <= b or b + c <= a:
        return "invalid"
    if a == b == c:
        return "equilateral"
    if a == b or b == c or a == c:
        return "isosceles"
    return "scalene"
