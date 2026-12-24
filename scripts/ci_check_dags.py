"""Fail if any DAG file has an import error or an expected DAG is missing.

Runs Airflow's own DagBag parser, which is what the scheduler does: catches
syntax errors, bad imports at module level, cycles and invalid DAG arguments.
"""

from __future__ import annotations

import sys

from airflow.models import DagBag

EXPECTED = {
    "stock_elt_daily": 14,
    "stock_source_monthly": 2,
    "stock_documents_rag": 4,
}


def main() -> int:
    bag = DagBag(dag_folder="dags", include_examples=False)
    problems = [f"{path}: {error}" for path, error in bag.import_errors.items()]
    for dag_id, task_count in EXPECTED.items():
        dag = bag.dags.get(dag_id)
        if dag is None:
            problems.append(f"missing DAG {dag_id}")
        elif len(dag.tasks) != task_count:
            problems.append(f"{dag_id} has {len(dag.tasks)} tasks, expected {task_count}")
    for dag_id, dag in sorted(bag.dags.items()):
        print(f"{dag_id}: {len(dag.tasks)} tasks, schedule={dag.timetable.summary}")
    if problems:
        print("\n".join(problems), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
