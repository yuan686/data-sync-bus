#!/usr/bin/env python3
"""
语义回写脚本：把 agent 维护的 semantics.json 回写进 merged-graph.json。

用法：
    python write-semantics.py --graph <merged-graph.json> --semantics <semantics.json>

semantics.json 结构（agent 产出）：
{
  "version": 2,
  "community_labels": {"<community_id>": "<名称>"},
  "community_label_sources": {"<community_id>": "<源码/文档位置>"},
  "edges": [
    {"source": "<node_id>", "target": "<node_id>", "label": "calls",
     "relation": "OBSERVED", "source_ref": "<调用方 + 实现方源码位置>"}
  ],
  "node_summaries": {"<node_id>": "<摘要>"},
  "node_summary_sources": {"<node_id>": "<源码/文档位置>"}
}
"""

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path


def load_json(path: Path) -> dict:
    if not path.exists():
        sys.exit(f"ERROR: file not found: {path}")
    try:
        with open(path, encoding="utf-8-sig") as f:
            value = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        sys.exit(f"ERROR: cannot read valid JSON from {path}: {exc}")
    if not isinstance(value, dict):
        sys.exit(f"ERROR: top-level JSON value must be an object: {path}")
    return value


def resolve_node_id(nmap: dict, token: str) -> str:
    """Resolve by id only; labels can collide and must not create edges."""
    if token in nmap:
        return token
    sys.exit(f"ERROR: node id '{token}' 未找到；请用图中实际 node id，不接受 label 或模糊匹配")


def require_source(source: object, description: str) -> str:
    if not isinstance(source, str) or not source.strip() or source.strip().lower() in {"unknown", "未知", "n/a"}:
        sys.exit(f"ERROR: {description} 必须提供可复核的 source_ref")
    return source.strip()


def atomic_write_json(path: Path, value: dict) -> None:
    """Write beside the target and replace atomically so failures preserve the original graph."""
    temp_path = None
    try:
        original_mode = path.stat().st_mode
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="\n", dir=path.parent,
            prefix=f".{path.name}.", suffix=".tmp", delete=False,
        ) as temp_file:
            temp_path = Path(temp_file.name)
            json.dump(value, temp_file, ensure_ascii=False, indent=2)
            temp_file.write("\n")
        os.chmod(temp_path, original_mode)
        os.replace(temp_path, path)
    finally:
        if temp_path is not None and temp_path.exists():
            temp_path.unlink()


def main() -> None:
    parser = argparse.ArgumentParser(description="回写语义到 merged-graph.json")
    parser.add_argument("--graph", required=True, help="merged-graph.json 路径")
    parser.add_argument("--semantics", required=True, help="semantics.json 路径")
    args = parser.parse_args()

    graph_path = Path(args.graph)
    sem_path = Path(args.semantics)

    if graph_path.is_symlink():
        sys.exit(f"ERROR: refusing to replace a symlink: {graph_path}")
    graph = load_json(graph_path)
    sem = load_json(sem_path)
    if sem.get("version") != 2:
        sys.exit("ERROR: semantics.json must use version 2; add evidence source maps before writing")

    nodes = graph.get("nodes", [])
    communities = graph.get("communities", [])
    graph_edges = graph.get("edges", [])
    if not isinstance(nodes, list) or not isinstance(communities, list) or not isinstance(graph_edges, list):
        sys.exit("ERROR: graph nodes, communities, and edges must be arrays")
    if any(not isinstance(edge, dict) for edge in graph_edges):
        sys.exit("ERROR: every graph edge must be an object")
    nmap = {}
    for node in nodes:
        if not isinstance(node, dict) or not isinstance(node.get("id"), str) or not node["id"].strip():
            sys.exit("ERROR: every graph node must be an object with a non-empty string id")
        if node["id"] in nmap:
            sys.exit(f"ERROR: duplicate graph node id: {node['id']}")
        nmap[node["id"]] = node

    community_ids = set()
    for community in communities:
        if not isinstance(community, dict) or community.get("id") is None:
            sys.exit("ERROR: every graph community must be an object with an id")
        community_ids.add(str(community["id"]))

    community_labels = sem.get("community_labels", {})
    community_sources = sem.get("community_label_sources", {})
    node_summaries = sem.get("node_summaries", {})
    summary_sources = sem.get("node_summary_sources", {})
    semantic_edges = sem.get("edges", [])
    for label, value in (("community_labels", community_labels), ("community_label_sources", community_sources),
                         ("node_summaries", node_summaries), ("node_summary_sources", summary_sources)):
        if not isinstance(value, dict):
            sys.exit(f"ERROR: {label} must be an object")
    if not isinstance(semantic_edges, list):
        sys.exit("ERROR: edges must be an array")

    for cid, label in community_labels.items():
        if str(cid) not in community_ids:
            sys.exit(f"ERROR: community id '{cid}' does not exist in the merged graph")
        if not isinstance(label, str) or not label.strip():
            sys.exit(f"ERROR: community label for '{cid}' must be a non-empty string")
        require_source(community_sources.get(cid), f"community '{cid}'")
    if set(community_sources) != set(community_labels):
        sys.exit("ERROR: community_label_sources keys must exactly match community_labels")

    for node_id, summary in node_summaries.items():
        if node_id not in nmap:
            sys.exit(f"ERROR: summary node id '{node_id}' does not exist in the merged graph")
        if not isinstance(summary, str) or not summary.strip():
            sys.exit(f"ERROR: node summary for '{node_id}' must be a non-empty string")
        require_source(summary_sources.get(node_id), f"node summary '{node_id}'")
    if set(summary_sources) != set(node_summaries):
        sys.exit("ERROR: node_summary_sources keys must exactly match node_summaries")

    prepared_edges = []
    for edge in semantic_edges:
        if not isinstance(edge, dict):
            sys.exit("ERROR: each semantic edge must be an object")
        if "confidence" in edge:
            sys.exit("ERROR: confidence scores are not accepted; use observed evidence, not pseudo-precision")
        src_token, tgt_token = edge.get("source"), edge.get("target")
        label, relation = edge.get("label"), edge.get("relation")
        if not isinstance(src_token, str) or not src_token.strip() or not isinstance(tgt_token, str) or not tgt_token.strip():
            sys.exit("ERROR: every semantic edge needs non-empty source and target ids")
        if not isinstance(label, str) or not label.strip():
            sys.exit("ERROR: every semantic edge needs a non-empty label")
        if relation != "OBSERVED":
            sys.exit("ERROR: only OBSERVED semantic edges may be written to the graph")
        source_ref = require_source(edge.get("source_ref"), f"edge {src_token} -> {tgt_token}")
        prepared_edges.append((resolve_node_id(nmap, src_token.strip()), resolve_node_id(nmap, tgt_token.strip()),
                               label.strip(), relation, source_ref))

    # 1) 社区命名回写 communities[].label
    for c in communities:
        cid = str(c.get("id"))
        if cid in community_labels and community_labels[cid]:
            c["label"] = community_labels[cid]
            c["label_source_ref"] = community_sources[cid]

    # 2) 跨仓边追加（同 source+target+label 去重）
    existing = {}
    for graph_edge in graph_edges:
        key = (graph_edge.get("source"), graph_edge.get("target"), graph_edge.get("label"))
        existing.setdefault(key, graph_edge)
    added = 0
    evidence_updated = 0
    for src, tgt, label, relation, source_ref in prepared_edges:
        key = (src, tgt, label)
        if key in existing:
            if not existing[key].get("source_ref"):
                existing[key]["source_ref"] = source_ref
                existing[key].setdefault("relation", relation)
                evidence_updated += 1
            continue
        new_edge = {
            "source": src,
            "target": tgt,
            "relation": relation,
            "label": label,
            "source_ref": source_ref,
        }
        graph.setdefault("edges", []).append(new_edge)
        existing[key] = new_edge
        added += 1

    # 3) 节点摘要回写 nodes[].summary
    for nid, summary in node_summaries.items():
        nmap[nid]["summary"] = summary
        nmap[nid]["summary_source_ref"] = summary_sources[nid]

    atomic_write_json(graph_path, graph)

    print(
        f"回写完成：社区命名 {len(community_labels)} 个、"
        f"跨仓边新增 {added} 条、补充边证据 {evidence_updated} 条、"
        f"节点摘要 {len(node_summaries)} 个 → {graph_path}"
    )


if __name__ == "__main__":
    main()
