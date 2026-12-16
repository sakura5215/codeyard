class Stack:
    """一个简单的栈：push 入栈，pop 出栈，peek 看栈顶不弹出。"""

    def __init__(self):
        self._items = []

    def push(self, item):
        self._items.append(item)

    def pop(self):
        if not self._items:
            raise IndexError("pop from empty stack")
        return self._items.pop()

    def peek(self):
        if not self._items:
            raise IndexError("peek at empty stack")
        return self._items[-1]

    def size(self):
        return len(self._items)

    def is_empty(self):
        return not self._items
