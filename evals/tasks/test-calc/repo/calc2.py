def evaluate(expr):
    """从左到右计算加减表达式，token 用空格分隔。

    "1 + 2 - 3" -> 0；结构不完整或出现别的字符时抛 ValueError。
    """
    tokens = expr.split()
    if not tokens:
        raise ValueError("empty expression")
    try:
        total = int(tokens[0])
    except ValueError:
        raise ValueError("bad number: %r" % tokens[0])
    i = 1
    while i < len(tokens):
        op = tokens[i]
        if op not in ("+", "-"):
            raise ValueError("bad operator: %r" % op)
        try:
            n = int(tokens[i + 1])
        except IndexError:
            raise ValueError("missing operand")
        except ValueError:
            raise ValueError("bad number: %r" % tokens[i + 1])
        total = total + n if op == "+" else total - n
        i += 2
    return total
