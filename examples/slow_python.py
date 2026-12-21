"""Deliberately slow / complex Python. Run:  sparkcheck complexity examples/slow_python.py"""


def find_duplicates(items: list):
    seen = []
    dupes = []
    for item in items:
        if item in seen:  # O(n) lookup inside a loop
            dupes.append(item)
        else:
            seen.append(item)
    return dupes


def build_report(rows):
    out = ""
    for r in rows:
        out += f"{r}\n"  # string copied every iteration
    return out


def process_queue(tasks):
    queue = list(tasks)
    done = []
    while queue:
        done.append(queue.pop(0))  # shifts the whole list
    return done


def closest_pair(points):
    best = None
    for a in points:
        for b in points:  # O(n²)
            if a is not b:
                d = abs(a - b)
                if best is None or d < best:
                    best = d
    return best


def fib(n):
    if n < 2:
        return n
    return fib(n - 1) + fib(n - 2)  # O(2^n)


def top_k_each_step(stream, k):
    window = []
    result = []
    for x in stream:
        window.append(x)
        result.append(sorted(window)[-k:])  # sort every iteration
    return result


def classify(order, user, config, region, flags, now, retries):
    if order is None:
        return "invalid"
    if user.is_admin:
        if config.get("override"):
            return "override"
    for item in order.items:
        if item.qty > 0:
            if item.price > 100 and region in ("EU", "US"):
                for f in flags:
                    if f == "promo":
                        if now.hour < 12 or retries > 3:
                            return "promo-morning"
                        else:
                            continue
            elif item.price > 50:
                return "mid"
            else:
                return "low"
    try:
        return config["default"]
    except KeyError:
        return "unknown"


def score_rows(df):
    total = 0
    for _, row in df.iterrows():
        total += row["a"] * row["b"]
    df["c"] = df.apply(lambda r: r["a"] + r["b"], axis=1)
    return total
