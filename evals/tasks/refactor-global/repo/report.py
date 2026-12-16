RATE = 0.5
items = []


def load(path):
    global items
    with open(path) as f:
        items = [line.strip() for line in f if line.strip()]


def total():
    return sum(int(x) for x in items)


def report():
    return "items={} total={} rate={}".format(len(items), total(), RATE)


if __name__ == "__main__":
    load("data.txt")
    print(report())
