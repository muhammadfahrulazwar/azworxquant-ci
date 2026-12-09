"""Deterministic Knowledge Graph and evidence-based retrieval for V6.1 Mission 08.

Pure-stdlib directed graph core grounded in verified episodic memory, with
optional NetworkX (BSD-3-Clause) DiGraph export and SQLite retrieval benchmark.
"""

from contextlib import closing
from pathlib import Path
import sqlite3
import time

from azworxquant.v6.learning import _validate_external_path, verified_episodes


class KnowledgeGraph:
    """Pure-stdlib directed knowledge graph using complete cryptographic identifiers."""

    def __init__(self) -> None:
        self.nodes: dict[str, dict] = {}
        self.edges: dict[str, list[tuple[str, str]]] = {}

    def add_node(self, node_id: str, **attrs) -> None:
        self.nodes[node_id] = dict(attrs)
        self.edges.setdefault(node_id, [])

    def add_edge(self, src: str, dst: str, relation: str) -> None:
        self.edges.setdefault(src, []).append((dst, relation))

    def successors(self, node_id: str) -> list[tuple[str, str]]:
        return list(self.edges.get(node_id, ()))

    def to_networkx(self):
        """Export this graph as a networkx.DiGraph when networkx is installed."""
        import networkx as nx

        g = nx.DiGraph()
        for node_id, attrs in self.nodes.items():
            g.add_node(node_id, **attrs)
        for src, targets in self.edges.items():
            for dst, relation in targets:
                g.add_edge(src, dst, relation=relation)
        return g


def build_knowledge_graph(memory_path: Path) -> KnowledgeGraph:
    """Build a directed knowledge graph from cryptographically verified episodes."""
    episodes = verified_episodes(memory_path)
    graph = KnowledgeGraph()

    for ep in episodes:
        ep_id = ep["episode_id"]
        ds_sha = ep["dataset_sha256"]
        strategy = ep["strategy"]
        regime = ep["regime_tag"]
        rollback = ep["rollback_reference"]
        contra = ep["contradiction"]

        ep_node = f"episode:{ep_id}"
        strat_node = f"strategy:{strategy}"
        ds_node = f"dataset:{ds_sha}"
        regime_node = f"regime:{regime}"

        graph.add_node(
            ep_node,
            kind="episode",
            episode_id=ep_id,
            experiment_id=ep["experiment_id"],
            status=ep["status"],
        )
        graph.add_node(strat_node, kind="strategy", name=strategy)
        graph.add_node(ds_node, kind="dataset", sha256=ds_sha)
        graph.add_node(regime_node, kind="regime", tag=regime)

        graph.add_edge(ep_node, strat_node, "evaluates")
        graph.add_edge(ep_node, ds_node, "uses_dataset")
        graph.add_edge(ep_node, regime_node, "classified_as")
        if rollback:
            rb_node = f"run:{rollback}"
            graph.add_node(rb_node, kind="rollback_reference", run_id=rollback)
            graph.add_edge(ep_node, rb_node, "rollback_to")
        if contra:
            c_node = f"contradiction:{ep_id}"
            graph.add_node(c_node, kind="contradiction", text=contra)
            graph.add_edge(ep_node, c_node, "records_contradiction")

    return graph


def retrieve_evidence(
    graph: KnowledgeGraph,
    *,
    strategy: str | None = None,
    regime_tag: str | None = None,
) -> list[dict]:
    """Retrieve evidence-linked episodes matching strategy and/or regime_tag."""
    results = []
    for node_id in sorted(graph.nodes):
        attrs = graph.nodes[node_id]
        if attrs.get("kind") != "episode":
            continue
        succs = graph.successors(node_id)
        targets = {dst for dst, _ in succs}
        if strategy is not None and f"strategy:{strategy}" not in targets:
            continue
        if regime_tag is not None and f"regime:{regime_tag}" not in targets:
            continue
        results.append(
            {
                "node": node_id,
                "episode_id": attrs["episode_id"],
                "experiment_id": attrs["experiment_id"],
                "status": attrs["status"],
                "relations": sorted(
                    ({"target": dst, "relation": rel} for dst, rel in succs),
                    key=lambda item: (item["relation"], item["target"]),
                ),
            }
        )
    return results


def benchmark_retrieval(
    memory_path: Path,
    *,
    strategy: str | None = None,
    regime_tag: str | None = None,
    iterations: int = 50,
) -> dict:
    """Benchmark in-memory KnowledgeGraph retrieval against direct SQLite queries."""
    resolved = _validate_external_path(memory_path)
    graph = build_knowledge_graph(resolved)

    t0 = time.perf_counter()
    kg_count = 0
    for _ in range(iterations):
        kg_count = len(retrieve_evidence(graph, strategy=strategy, regime_tag=regime_tag))
    kg_ms = (time.perf_counter() - t0) * 1000.0

    query = "SELECT episode_id FROM episodes WHERE 1=1"
    params: list[str] = []
    if strategy is not None:
        query += " AND strategy = ?"
        params.append(strategy)
    if regime_tag is not None:
        query += " AND regime_tag = ?"
        params.append(regime_tag)

    t1 = time.perf_counter()
    sql_count = 0
    with closing(sqlite3.connect(resolved.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        for _ in range(iterations):
            sql_count = len(db.execute(query, params).fetchall())
    sqlite_ms = (time.perf_counter() - t1) * 1000.0

    return {
        "iterations": iterations,
        "matched_episodes": kg_count,
        "sqlite_matched": sql_count,
        "kg_total_ms": round(kg_ms, 3),
        "sqlite_total_ms": round(sqlite_ms, 3),
    }
