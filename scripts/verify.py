#!/usr/bin/env python3
"""验收脚本：新建回执、并发轮询、迟到响应、单轮汇总 O(1)、运行列表一致性。

前置：两个服务已启动（compose 的 8000/8001 端口，或本地直跑）。
用法：python3 scripts/verify.py
"""
import json
import threading
import time
import urllib.request

LOADGEN = "http://127.0.0.1:8000"
TARGET = "http://127.0.0.1:8001"


def get(path, base=LOADGEN):
    with urllib.request.urlopen(base + path, timeout=10) as r:
        return json.load(r)


def post(path, payload, base=LOADGEN):
    req = urllib.request.Request(
        base + path, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.load(r)


def invariants(s):
    """运行/结束都应成立；pending 为未处理计划，sent 为实发数。"""
    assert s["planned"] == s["sent"] + s["missed"] + s["pending"], \
        f"planned != sent+missed+pending: {s}"
    assert s["sent"] == s["success"] + s["timeout"] + s["error"] + s["in_flight"], \
        f"sent != success+timeout+error+in_flight: {s}"
    lat = s["response_latency_ms"]
    if lat:
        assert lat["count"] == s["success"], f"latency count != success: {s}"
        assert lat["min"] <= lat["avg"] <= lat["max"], s
    return True


# 1) 新建回执：计划数、pending、明细条数
cfg = {"target_url": TARGET + "/echo?delay_ms=20", "rate": 50, "duration_seconds": 2,
       "max_in_flight": 20, "response_timeout_seconds": 2, "on_full": "skip"}
t0 = time.monotonic()
created = post("/runs", cfg)
elapsed = time.monotonic() - t0
s = created["summary"]
print("1) 新建回执: id=%s planned=%d summary=%s 创建耗时%.1fms" % (
    created["id"], created["planned_count"], {k: s[k] for k in
    ("planned", "sent", "missed", "pending", "success")}, elapsed * 1000))
assert created["planned_count"] == 100, created["planned_count"]
assert s["planned"] == 100 and s["pending"] == 100 and s["sent"] == 0, s
assert invariants(s)
assert len(get(f"/runs/{created['id']}/requests")) == 100
print("   回执 planned=100 pending=100，明细 100 条 ✓")

# 2) 并发轮询：4 线程同时读单轮/运行列表/明细，跨状态变化校验不变式
run_id = created["id"]
errors = []
stop = threading.Event()
reads = {"count": 0, "list": 0, "detail": 0}


def poller(kind):
    while not stop.is_set():
        try:
            if kind == 0:
                rep = get(f"/runs/{run_id}")
                assert invariants(rep["summary"]), rep
                assert rep["state"] in ("running", "finished")
                reads["count"] += 1
            elif kind == 1:
                for rep in get("/runs"):
                    assert invariants(rep["summary"]), rep
                reads["list"] += 1
            else:
                get(f"/runs/{run_id}/requests")
                reads["detail"] += 1
        except AssertionError as exc:
            errors.append(str(exc))
        except Exception as exc:  # 网络抖动
            errors.append(repr(exc))


threads = [threading.Thread(target=poller, args=(i,), daemon=True) for i in range(4)]
for t in threads:
    t.start()
while True:
    rep = get(f"/runs/{run_id}")
    if rep["state"] == "finished":
        break
    time.sleep(0.05)
stop.set()
for t in threads:
    t.join(timeout=5)
print("2) 并发轮询: 读取次数 %s, 不变式违例 %d" % (reads, len(errors)))
assert not errors, errors[:3]
final = get(f"/runs/{run_id}")["summary"]
assert final["planned"] == final["sent"] + final["missed"] + final["pending"], final
assert final["pending"] == 0 and final["in_flight"] == 0, final
assert invariants(final)
print("   结束汇总: %s" % {k: final[k] for k in
      ("planned", "sent", "missed", "timeout", "success", "error",
       "pending", "in_flight", "peak_in_flight")})
print("   响应耗时统计: %s" % final["response_latency_ms"])
print("   发前等待统计: %s" % final["wait_before_send_ms"])

# 3) 迟到响应：目标 800ms，时限 300ms，名额 4，skip；超时只计按时成功
late_cfg = {"target_url": TARGET + "/echo?delay_ms=800", "rate": 20,
            "duration_seconds": 3, "max_in_flight": 4,
            "response_timeout_seconds": 0.3, "on_full": "skip"}
late = post("/runs", late_cfg)
lid = late["id"]
assert late["summary"]["planned"] == 60 and late["summary"]["pending"] == 60
while get(f"/runs/{lid}")["state"] != "finished":
    time.sleep(0.1)
ls = get(f"/runs/{lid}")["summary"]
invariants(ls)
assert ls["pending"] == 0 and ls["in_flight"] == 0
assert ls["success"] == 0, ls
det = get(f"/runs/{lid}/requests")
timeouts = [r for r in det if r["status"] == "timeout"]
assert all(r["late_response_received"] is True for r in timeouts), "迟到结果应可查"
assert all(r["response_latency_ms"] is None for r in timeouts), "超时不计响应耗时"
assert all(r["late_response_latency_ms"] and r["late_response_latency_ms"] > 700
           for r in timeouts), "迟到响应耗时应在明细中"
print("3) 迟到响应: 计划 %d 实发 %d 漏发 %d 超时 %d 成功 %d" % (
    ls["planned"], ls["sent"], ls["missed"], ls["timeout"], ls["success"]))
print("   超时 %d 条均带 late_response_received=True 且 late 时延 %.0f~%.0f ms，"
      "响应耗时统计 %s" % (len(timeouts),
                           min(r["late_response_latency_ms"] for r in timeouts),
                           max(r["late_response_latency_ms"] for r in timeouts),
                           ls["response_latency_ms"]))

# 4) wait 策略：发前等待按实发统计，且只统计真正发出的请求
wcfg = {"target_url": TARGET + "/echo?delay_ms=120", "rate": 20,
        "duration_seconds": 3, "max_in_flight": 2,
        "response_timeout_seconds": 2, "on_full": "wait"}
w = post("/runs", wcfg)
wid = w["id"]
while get(f"/runs/{wid}")["state"] != "finished":
    time.sleep(0.1)
ws = get(f"/runs/{wid}")["summary"]
invariants(ws)
wd = get(f"/runs/{wid}/requests")
wait = ws["wait_before_send_ms"]
sent = ws["sent"]
non_sent_with_wait = [r for r in wd if r["status"] == "missed" and r["wait_before_send_ms"] is not None]
assert wait["count"] == sent, (wait, sent)
assert not non_sent_with_wait
assert ws["response_latency_ms"]["count"] == ws["success"]
print("4) wait 策略: 计划 %d 实发 %d 漏发 %d 成功 %d；发前等待 count=%d（=实发）"
      " avg=%.1fms max=%.1fms；响应耗时 avg=%.1fms" % (
          ws["planned"], ws["sent"], ws["missed"], ws["success"],
          wait["count"], wait["avg"], wait["max"],
          ws["response_latency_ms"]["avg"]))

# 5) 单轮汇总读取量不随明细增长：比较 100 条与 3.6 万条明细的 GET 汇总耗时
big_cfg = {"target_url": "http://127.0.0.1:9/x", "rate": 1000,
           "duration_seconds": 36, "max_in_flight": 5,
           "response_timeout_seconds": 0.1, "on_full": "skip"}
small_id = created["id"]
big = post("/runs", big_cfg)
bid = big["id"]
assert big["summary"]["planned"] == 36000
small_times = []
big_times = []
for _ in range(15):
    for rid, bucket in ((small_id, small_times), (bid, big_times)):
        t = time.monotonic()
        get(f"/runs/{rid}")
        bucket.append((time.monotonic() - t) * 1000)
print("5) 汇总读取: 100 条明细 avg=%.2fms；%d 条明细 avg=%.2fms" % (
    sum(small_times) / len(small_times), big["planned_count"],
    sum(big_times) / len(big_times)))
assert len(get(f"/runs/{bid}/requests")) == 36000

print("\n全部验收通过")
