import sys


def process(text):
    nums = [int(x) for x in text.split(",")]
    total = sum(nums)
    mean = total / len(nums)
    biggest = max(nums)
    return "count={} total={} mean={} max={}".format(len(nums), total, mean, biggest)


if __name__ == "__main__":
    print(process(sys.argv[1] if len(sys.argv) > 1 else "1,2,3"))
