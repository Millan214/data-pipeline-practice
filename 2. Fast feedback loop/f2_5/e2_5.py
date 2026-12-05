"""
1. Read data/raw/spaceship_titanic_test.csv with pandas and split PassengerId into its group part and its number-in-group part.
Print the rows in and the rows out.

2. Time that stage with time.perf_counter().
Then repeat the timing on the same data multiplied to about 1,000,000 rows,
for example with pd.concat([df] * 234), to see how the time grows.

3. At the top of the file, write a comment with your decision:
your rule for when this stage stays in pandas and when it moves to PySpark,
and your reason. Include one number, such as a row count or a memory size,
even if it's a guess.
"""

"""
DECISSION:
normal execution -> 0.0267 s
multiplied execution -> 1.4628 s

this process is very simple so it could stay in pandas
although if the process would require pyspark in the future all the code should be rewritten into pyspark,
because the data transfer step between pandas and pyspark is slow, so theres no point on splitting technologies in first place

so i would only leave this on pandas if im shure that the entire pipeline (from read to write) can be done in pandas
"""

import pandas as pd
import time

df_raw = pd.read_csv("../../data/raw/spaceship_titanic_test.csv")
df = df_raw

start = time.perf_counter()
df[["PassengerId_1", "PassengerId_2"]] = df["PassengerId"].str.split("_", n=1, expand=True)
print(f"{time.perf_counter() - start:.4f} s")

start = time.perf_counter()
df = pd.concat([df_raw] * 234)
df[["PassengerId_1", "PassengerId_2"]] = df["PassengerId"].str.split("_", n=1, expand=True)
print(f"{time.perf_counter() - start:.4f} s")
