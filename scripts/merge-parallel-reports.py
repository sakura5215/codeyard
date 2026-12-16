# -*- coding: utf-8 -*-
"""合并并行跑批的分任务报告（evals/results/p-*.json）成一份总报告。

用法（在仓库根目录）：python scripts/merge-parallel-reports.py <label>
输出 evals/results/<label>.json 与 <label>.md，字段结构与 cmd/bench 的报告一致。
"""
import glob
import json
import sys
from datetime import datetime

LABEL = sys.argv[1] if len(sys.argv) > 1 else "qwen3-direct-baseline"
OUT = "evals/results"


def main():
    parts = []
    for path in sorted(glob.glob(f"{OUT}/p-*.json")):
        with open(path, encoding="utf-8") as f:
            r = json.load(f)
        if not r.get("tasks"):
            continue
        parts.append((path, r))

    tasks = []
    for path, r in parts:
        for t in r["tasks"]:
            tasks.append(t)
    tasks.sort(key=lambda t: t["name"])

    total = len(tasks)
    passed = sum(1 for t in tasks if t["verify_passed"])
    duration = sum(t["elapsed_ms"] for t in tasks)
    report = {
        "label": LABEL,
        "stamp": datetime.now().strftime("%Y%m%d-%H%M%S"),
        "mode": "direct-parallel",
        "model": parts[0][1]["model"] if parts else "",
        "sandbox": parts[0][1]["sandbox"] if parts else "",
        "llm_url": parts[0][1]["llm_url"] if parts else "",
        "no_compaction": False,
        "subagents": False,
        "duration_ms": duration,
        "tasks": tasks,
    }
    with open(f"{OUT}/{LABEL}.json", "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)

    cats = {}
    for t in tasks:
        c = cats.setdefault(t["category"], {"n": 0, "p": 0, "in": 0, "out": 0, "comp": 0, "ms": 0})
        c["n"] += 1
        c["p"] += 1 if t["verify_passed"] else 0
        c["in"] += t["prompt_tokens"]
        c["out"] += t["completion_tokens"]
        c["comp"] += t["compactions"]
        c["ms"] += t["elapsed_ms"]

    b = []
    b.append(f"# CodeYard 评测报告：{LABEL}\n")
    b.append(f"- 时间：{datetime.now().strftime('%Y-%m-%d %H:%M')}；模式 direct-parallel（每任务一个进程并行跑，vLLM 并发 8）；模型 qwen3-4b-instruct（AWQ INT4，思考开）；沙箱 docker")
    b.append(f"- 上下文窗口 4096（vLLM max-model-len 与主循环一致）；压缩：开；子智能体：关")
    b.append(f"- 通过断言 {passed}/{total}（{passed/total*100:.1f}%）；累计运行 {len(tasks)} 个任务\n")
    b.append("## 分类别汇总\n")
    b.append("| 分类 | 通过 | 总数 | 成功率 | 平均输入 token | 平均输出 token | 平均压缩次数 | 平均耗时 |")
    b.append("|---|---|---|---|---|---|---|---|")
    for cat in sorted(cats):
        c = cats[cat]
        b.append(f"| {cat} | {c['p']} | {c['n']} | {c['p']/c['n']*100:.0f}% | {c['in']/c['n']:.0f} | {c['out']/c['n']:.0f} | {c['comp']/c['n']:.1f} | {c['ms']/c['n']/1000:.0f}s |")
    b.append("\n## 任务明细\n")
    b.append("| 任务 | 分类 | 结束 | 断言 | 轮数 | 输入 | 输出 | 缓存命中 | 压缩 | 省 token | 峰值 | 耗时 |")
    b.append("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for t in tasks:
        mark = "✓" if t["verify_passed"] else "✗"
        cr = (t.get("cached_ratio") or 0) * 100
        b.append(f"| {t['name']} | {t['category']} | {t['run_status']} | {mark} | {t['turns']} | {t['prompt_tokens']} | {t['completion_tokens']} | {cr:.0f}% | {t['compactions']} | {t['tokens_saved']} | {t['context_peak']} | {t['elapsed_ms']/1000:.0f}s |")
    with open(f"{OUT}/{LABEL}.md", "w", encoding="utf-8") as f:
        f.write("\n".join(b) + "\n")

    print(f"任务 {total} 个，通过 {passed}")
    for t in tasks:
        print(f"  {'PASS' if t['verify_passed'] else 'FAIL'} {t['name']:<16} {t['run_status']:<10} turns={t['turns']}")


if __name__ == "__main__":
    main()
