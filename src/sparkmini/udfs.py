"""Importable (picklable) functions for demos and tests - closures/lambdas are rejected by contract."""


def add(a, b):
    return a + b


def sub(a, b):
    return a - b


def is_even(x):
    return x % 2 == 0


def square(x):
    return x * x


def split_words(line):
    return line.split()


def word_one(w):
    return (w, 1)


def kv_mod10(x):
    return (x % 10, x)


def order_pair(row):
    return (row["user"], row["amount"])


def user_pair(row):
    return (row["user"], row["name"])


def amount_of(pair):
    return pair[1][0]


def explode3(x):
    return [x, x, x]
