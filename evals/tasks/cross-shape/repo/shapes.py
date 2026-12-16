import math


class Circle:
    def __init__(self, r):
        self.r = r

    def area(self):
        return math.pi * self.r * self.r


class Square:
    def __init__(self, a):
        self.a = a

    def area(self):
        return self.a * self.a
