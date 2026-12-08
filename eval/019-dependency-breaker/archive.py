"""thinkpad-server 已核实 SHA-256 后逐场复算；原运行失败的诊断资料也保留。"""
import hashlib
import json
from pathlib import Path
import sys
from datetime import datetime, timezone

from b1 import cases, read
from review import comparisons, review


def receipt(archive, job, number):
    root = archive / "report"
    status = int((archive / "exit.status").read_text())
    results = []
    planned = cases({"019-2": "cooldown", "019-3": "retry"}.get(number, "b1"))
    if number == "019-0":
        expected = [("smoke", root)]
    else:
        attempts = read(root/"attempts.json") if (root/"attempts.json").exists() else []
        expected = [(r["name"],root/r["directory"]) for r in attempts]
        seen = {k for k,_ in expected}
        expected.extend((c["name"], root/c["name"]) for c in planned if c["name"] not in seen)
    for name, work in expected:
        result = work / "result.json"
        if not result.exists():
            results.append({"case":name,"recorded":False})
            continue
        saved = read(result)
        rebuilt = review(work)
        if saved != rebuilt:
            raise ValueError(f"{name} 接收端复算与原回执不同")
        results.append({"case":name,"directory":work.name,"recorded":True,"measurement_valid":not rebuilt["invalid"],
                        "violations":rebuilt["violations"],"business_pass":rebuilt["business_pass"]})
    compare = root / "comparisons.json"
    if compare.exists() and comparisons(root, planned) != read(compare):
        raise ValueError("接收端配对结果与原回执不同")
    if number in ("019-1", "019-2", "019-3") and status == 0:
        if not compare.is_file() or {r["case"] for r in results if r["recorded"]} != {c["name"] for c in planned}:
            raise ValueError("正式任务报告成功，但归档缺少正式试次或配对回执")
        if number in ("019-2", "019-3") and not read(compare)["pairs"][0]["eligible"]:
            raise ValueError("发券参数配对未通过计量或正确性校验")
    if number == "019-0" and (status or not results[0].get("measurement_valid") or results[0].get("violations")):
        raise ValueError("夜间预检没有完整通过")
    containers = (archive / "containers-after.txt").read_text().splitlines()
    owned = {name for cpus in archive.rglob("cpus.json") for name in read(cpus)}
    leftovers = sorted(owned.intersection(containers))
    clock = (archive / "clock-after.txt").read_text().strip()
    tasklog = (archive / "task.log").read_text()
    if leftovers or ("WSL time sync before evaluation: active" in tasklog and clock!="active"):
        raise ValueError(f"运行环境回收未完成 containers={leftovers}, timesync={clock}")
    manifest = archive / "SHA256SUMS"
    return dict(job=job, exit_status=status, verified_at=datetime.now(timezone.utc).isoformat(),
                sha256_verified=True, timesync_after=clock, remaining_owned_containers=leftovers, manifest_sha256=hashlib.sha256(manifest.read_bytes()).hexdigest(),
                files=len(manifest.read_text().splitlines()), completed=len({r["case"] for r in results if r["recorded"]}),
                expected=1 if number=="019-0" else len(planned), rows=results)


if __name__ == "__main__":
    archive = Path(sys.argv[1])
    result = receipt(archive,sys.argv[2],sys.argv[3])
    temp = archive / "archive-receipt.tmp"
    temp.write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    temp.replace(archive/"archive-receipt.json")
