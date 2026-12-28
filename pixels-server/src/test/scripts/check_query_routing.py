"""Run against a local development server with native_agg_demo.orders and Trino."""
from concurrent.futures import ThreadPoolExecutor
import json
import subprocess
import sys
import time

BASE = "http://127.0.0.1:18901/api/query/"
SQL = "SELECT city, SUM(amount) AS total FROM orders GROUP BY city"
REQUEST = dict(query=SQL, schema="native_agg_demo", executionHint="IMMEDIATE", limitRows=10)
EXPECTED = [["A", "-4"], ["B", "0"], ["C", "4"], [None, "0"]]


def post(action, payload):
    data = subprocess.check_output(["curl", "-fsS", "--max-time", "8",
                                    "-H", "Content-Type: application/json",
                                    "-d", json.dumps(payload), BASE + action])
    return json.loads(data)


def execute(expected, fail=False, **overrides):
    request = {**REQUEST, **overrides}
    if request["schema"] is None:
        del request["schema"]
    submit = post("submit-query", request)
    assert submit.get("engine") == expected and submit["errorCode"] == 0, submit
    token = submit["traceToken"]
    end = time.monotonic() + 45
    while time.monotonic() < end:
        status = post("get-query-status", {"traceTokens": [token]})["queryStatuses"][token]
        if status == "FINISHED":
            break
        assert status in ("PENDING", "RUNNING"), status
        time.sleep(0.2)
    else:
        raise TimeoutError(token)
    result = post("get-query-result", {"traceToken": token})
    assert result["engine"] == expected and (result["errorCode"] != 0) == fail, result
    print(expected, request["executionHint"], "expected failure" if fail else result["rows"])
    return result


def check_groups(result):
    assert sorted(result["rows"], key=str) == sorted(EXPECTED, key=str), result
    assert [name.lower() for name in result["columnNames"]] == ["city", "total"], result


def main():
    for changes in [dict(engine="invalid"), dict(engine="native", schema=None), dict(limitRows=-1)]:
        rejected = post("submit-query", {**REQUEST, **changes})
        assert rejected["errorCode"] != 0 and not rejected.get("traceToken"), rejected

    if "--native-only" in sys.argv:
        # Separate process configured with default native and an unreachable Trino URL.
        for hint in ("IMMEDIATE", "RELAXED", "BEST_OF_EFFORT"):
            check_groups(execute("NATIVE", executionHint=hint))
        execute("TRINO", fail=True, engine="trino")
        check_groups(execute("NATIVE"))
        return

    for engine in ("native", "trino"):
        for hint in ("IMMEDIATE", "RELAXED", "BEST_OF_EFFORT"):
            check_groups(execute(engine.upper(), engine=engine, executionHint=hint))
    check_groups(execute("TRINO", query=SQL.replace("orders", "native_agg_demo.orders"), schema=None))
    with ThreadPoolExecutor(max_workers=4) as pool:
        tasks = [pool.submit(execute, engine.upper(), engine=engine, query="SELECT COUNT(*) AS n FROM orders")
                 for engine in ("native", "trino", "native", "trino")]
        for task in tasks:
            assert task.result()["rows"] == [["80"]]
    assert execute("NATIVE", engine="native", limitRows=0)["rows"] == []
    assert len(execute("NATIVE", engine="native", limitRows=1)["rows"]) == 1
    scan = execute("NATIVE", engine="native", limitRows=3,
                   query="SELECT amount AS total, city, amount FROM orders")
    assert len(scan["rows"]) == 3 and all(row[0] == row[2] for row in scan["rows"])
    assert [name.lower() for name in scan["columnNames"]] == ["total", "city", "amount"]
    execute("NATIVE", engine="native", fail=True, query="SELECT city FROM orders WHERE amount > 0")


if __name__ == "__main__":
    main()
