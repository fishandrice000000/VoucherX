"""选择容量场景并保留批次重复、静置及无效轮处理规则。"""

from copy import deepcopy


def catalog(document):
    """仅从声明列出场景，不加载 JAR、不创建输出目录或服务。"""
    if document.get("mode") != "capacity":
        raise ValueError("场景选择仅适用于 capacity 配置")
    definitions = document.get("rounds", [])
    if not isinstance(definitions, list) or not definitions:
        raise ValueError("场景配置需要非空 [[rounds]]")
    rows, names = [], set()
    for definition in definitions:
        name = definition.get("name") if isinstance(definition, dict) else None
        if not isinstance(name, str) or not name or name in names:
            raise ValueError("场景名称须为非空且不重复的字符串")
        names.add(name)
        metadata = definition.get("scenario", {})
        if not isinstance(metadata, dict):
            raise ValueError(f"{name}.scenario 须为表")
        stages = definition.get("stages", [])
        if not isinstance(stages, list) or any(not isinstance(stage, dict) for stage in stages):
            raise ValueError(f"{name}.stages 须为阶段表数组")
        rows.append({"name": name, "description": metadata.get("description", ""),
                     "frozen": metadata.get("frozen", False),
                     "minimum_valid_trials": metadata.get("minimum_valid_trials", 5),
                     "stages": stages})
        if "arrivals" in definition:
            rows[-1]["arrivals"] = definition["arrivals"]
    batch = document.get("batch", {})
    if not isinstance(batch, dict):
        raise ValueError("batch 须为表")
    sequence = batch.get("sequence", [row["name"] for row in rows])
    if not isinstance(sequence, list) or any(not isinstance(name, str) or name not in names for name in sequence):
        raise ValueError("batch.sequence 须为已声明的场景名称数组")
    for row in rows:
        row["selected_by_default"] = row["name"] in sequence
    return rows


def select_scenarios(document, names=None, *, all_scenarios=False):
    """筛选场景及既有顺序；显式选择默认批次外的场景时将其加入顺序。"""
    available = [row["name"] for row in catalog(document)]
    if all_scenarios and names:
        raise ValueError("--all-scenarios 与 --scenario 不能同时使用")
    chosen = available if all_scenarios else names
    if not chosen or len(set(chosen)) != len(chosen):
        raise ValueError("--scenario 须选择至少一个不重复的场景")
    unknown = set(chosen) - set(available)
    if unknown:
        raise ValueError("找不到场景：" + ", ".join(sorted(unknown)))
    result = deepcopy(document)
    batch = result.setdefault("batch", {})
    if batch.get("strategy", "sequence") != "sequence":
        raise ValueError("场景选择需要 sequence 批次；CPU 搜索请使用原批次配置")
    sequence = batch.get("sequence", available)
    if not isinstance(sequence, list) or any(name not in available for name in sequence):
        raise ValueError("batch.sequence 引用了未定义的场景")
    batch["sequence"] = [name for name in sequence if name in chosen]
    batch["sequence"].extend(name for name in chosen if name not in batch["sequence"])
    result["rounds"] = [row for row in result["rounds"] if row["name"] in chosen]
    return result
