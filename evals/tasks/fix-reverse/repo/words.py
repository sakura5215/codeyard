def reverse_words(sentence):
    """按单词倒序排列句子，单词内部的字母顺序不变。

    "hello world" -> "world hello"
    """
    return " ".join(sentence[::-1].split())
