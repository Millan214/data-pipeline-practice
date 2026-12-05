# 2.2 Chain small steps with DataFrame.transform()
#
# df.transform(fn) calls fn(df) and returns the result, so steps can be chained
# like items.filter(isActive).map(toDto) in TypeScript.
#
# Exercise: rewrite clean_orders from 2.1 so the two `df = ...` lines become
# one chained expression using .transform().

def remove_duplicates(df):
    return df.drop_duplicates()

def remove_nulls(df):
    return df.dropna()

def replace_empty_strings(df):
    return df.replace('', None)

def main(df):
    return df.transform(replace_empty_strings) \
           .transform(remove_nulls) \
           .transform(remove_duplicates)
           