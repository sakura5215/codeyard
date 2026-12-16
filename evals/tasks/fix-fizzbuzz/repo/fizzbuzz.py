def fizzbuzz(n):
    if n % 5 == 0:
        return "Buzz"
    elif n % 15 == 0:
        return "FizzBuzz"
    elif n % 3 == 0:
        return "Fizz"
    return str(n)


if __name__ == "__main__":
    for n in range(1, 101):
        print(fizzbuzz(n))
