"""Run under the Airflow interpreter, including inside the official image."""

import runpy
import unittest
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

DAG_PATH = Path(__file__).resolve().parents[1] / "dags" / "walmart_retail.py"


class TestRetailDags(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = runpy.run_path(str(DAG_PATH))

    def test_graphs(self):
        for target, first in [("databricks", "trigger_databricks"), ("local", "load_local_delta")]:
            with self.subTest(target=target):
                dag = self.module[f"walmart_{target}"]
                dag.validate()
                dag.check_cycle()
                self.assertEqual(dag.max_active_runs, 1)
                self.assertFalse(dag.catchup)
                self.assertIsNone(dag.schedule)
                tasks = dag.topological_sort()
                expected = [first, "dbt_snapshot", "dbt_run", "dbt_test"]
                self.assertEqual([t.task_id for t in tasks], expected)
                for i, task in enumerate(tasks):
                    self.assertEqual(task.upstream_task_ids, set(expected[i - 1 : i]))
                    self.assertEqual(task.trigger_rule, "all_success")
                    self.assertEqual(task.retries, 2)
                    self.assertTrue(task.retry_exponential_backoff)
                    self.assertGreaterEqual(task.retry_delay, timedelta(minutes=1))
                    self.assertFalse(task.do_xcom_push)
                    self.assertFalse(task.skip_on_exit_code)
                    if i:
                        self.assertIn(
                            f"scripts.warehouse {target} --step {expected[i][4:]}",
                            task.bash_command,
                        )

    def test_run_values_are_data_not_shell_code(self):
        dag = self.module["walmart_databricks"]
        task = dag.get_task("trigger_databricks")
        context = {"dag": dag, "run_id": "example run", "ti": SimpleNamespace(try_number=2)}
        task.render_template_fields(context)
        self.assertIn("scripts.trigger_bronze", task.bash_command)
        self.assertNotIn("example run", task.bash_command)
        self.assertEqual(task.env["WALMART_RUN_ID"], "walmart_databricks|example run")
        self.assertEqual(task.env["WALMART_TRY_NUMBER"], "2")


if __name__ == "__main__":
    unittest.main()
