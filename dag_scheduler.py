#!/usr/bin/env python3
"""dag_scheduler - DAG task scheduler."""
import argparse, json, sys, time
from collections import defaultdict, deque

class DAGScheduler:
    def __init__(self):
        self.tasks = {}; self.deps = defaultdict(set); self.rdeps = defaultdict(set)
    def add_task(self, name, deps=None, fn=None):
        self.tasks[name] = {"fn": fn or (lambda n=name: print(f"  Running {n}")), "status": "pending"}
        for d in (deps or []):
            self.deps[name].add(d); self.rdeps[d].add(name)
    def _ready(self):
        return [t for t, info in self.tasks.items()
                if info["status"] == "pending" and all(self.tasks[d]["status"] == "done" for d in self.deps[t])]
    def run(self, parallel=False):
        order = []; wave = 0
        while True:
            ready = self._ready()
            if not ready:
                pending = [t for t, i in self.tasks.items() if i["status"] == "pending"]
                if pending: print(f"Deadlock! Stuck: {pending}"); break
                else: break
            wave += 1
            print(f"Wave {wave}: {ready}")
            for t in ready:
                self.tasks[t]["fn"]()
                self.tasks[t]["status"] = "done"
                order.append(t)
        return order
    def topo_sort(self):
        in_degree = {t: len(self.deps[t]) for t in self.tasks}
        q = deque(t for t, d in in_degree.items() if d == 0)
        order = []
        while q:
            t = q.popleft(); order.append(t)
            for dep in self.rdeps[t]:
                in_degree[dep] -= 1
                if in_degree[dep] == 0: q.append(dep)
        return order if len(order) == len(self.tasks) else None
    def visualize(self):
        for t in self.tasks:
            deps = self.deps[t]
            print(f"  {t} <- {list(deps) if deps else '(none)'}")

def main():
    p = argparse.ArgumentParser(description="DAG task scheduler")
    p.add_argument("--demo", action="store_true", default=True)
    a = p.parse_args()
    s = DAGScheduler()
    s.add_task("fetch_data")
    s.add_task("parse_config")
    s.add_task("validate", deps=["fetch_data", "parse_config"])
    s.add_task("transform", deps=["validate"])
    s.add_task("load_model", deps=["parse_config"])
    s.add_task("predict", deps=["transform", "load_model"])
    s.add_task("report", deps=["predict"])
    print("Task graph:"); s.visualize()
    print(f"\nTopological order: {s.topo_sort()}")
    print("\nExecution:")
    s.run()

if __name__ == "__main__": main()
