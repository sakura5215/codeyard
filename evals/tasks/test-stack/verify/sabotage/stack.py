class Stack:
    """破坏版实现：pop 返回栈底的元素而不是栈顶（用于验证模型写的测试是否真的有效）。"""

    def __init__(self):
        self._items = []

    def push(self, item):
        self._items.append(item)

    def pop(self):
        if not self._items:
            raise IndexError("pop from empty stack")
        return self._items[0]

    def peek(self):
        if not self._items:
            raise IndexError("peek at empty stack")
        return self._items[0]

    def size(self):
        return len(self._items)

    def is_empty(self):
        return not self._items
