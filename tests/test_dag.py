"""Check the installed DAG with the Airflow interpreter and DagBag."""

from datetime import timedelta
import os
from pathlib import Path
import unittest

try:
    from airflow.configuration import conf
    from airflow.models import DagBag
    from airflow.operators.bash import BashOperator
    from airflow.utils.dag_cycle_tester import check_cycle
except ModuleNotFoundError as error:
    if error.name != "airflow":
        raise
    DagBag = None


@unittest.skipIf(DagBag is None, "Run with the Airflow interpreter")
class PipelineDagTest(unittest.TestCase):
    """Assert topology and runtime limits without running pipeline tasks."""

    @classmethod
    def setUpClass(cls) -> None:
        path = Path(os.environ["AIRFLOW_HOME"]) / "dags" / "api_events_pipeline.py"
        cls.bag = DagBag(dag_folder=str(path), include_examples=False)
        cls.dag = cls.bag.dags.get("api_events_pipeline")

    def test_dagbag(self) -> None:
        self.assertEqual(self.bag.import_errors, {})
        self.assertIsNotNone(self.dag)
        self.assertEqual(self.dag.dag_id, "api_events_pipeline")
        check_cycle(self.dag)

    def test_topology(self) -> None:
        predecessors = {
            "validate_source": set(),
            "ingest_bronze": {"validate_source"},
            "transform_requests": {"ingest_bronze"},
            "transform_responses": {"ingest_bronze"},
            "validate_silver": {"transform_requests", "transform_responses"},
            "build_gold": {"validate_silver"},
            "validate_gold": {"build_gold"},
            "publish_serving": {"validate_gold"},
        }
        self.assertEqual({task.task_id: task.upstream_task_ids for task in self.dag.tasks}, predecessors)

    def test_execution_configuration(self) -> None:
        self.assertEqual(conf.get("core", "executor"), "LocalExecutor")
        self.assertIsNone(self.dag.schedule_interval)
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.max_active_runs, 1)
        self.assertEqual(self.dag.max_active_tasks, 2)
        self.assertEqual(self.dag.dagrun_timeout, timedelta(minutes=45))
        self.assertEqual(self.dag.timezone.name, "UTC")
        self.assertEqual(set(self.dag.tags), {"data-engineering", "medallion", "pyspark", "delta-lake"})
        for task in self.dag.tasks:
            self.assertIsInstance(task, BashOperator)
            self.assertIn("PYSPARK_PYTHON", task.bash_command)
            self.assertFalse(task.skip_on_exit_code)
            self.assertEqual(task.retries, 2)
            self.assertEqual(task.retry_delay, timedelta(minutes=1))
            self.assertEqual(task.execution_timeout, timedelta(minutes=15))
            self.assertEqual(task.do_xcom_push, task.task_id == "build_gold")
        publisher = self.dag.get_task("publish_serving")
        self.assertEqual(publisher.trigger_rule, "all_success")
        self.assertEqual(publisher.env, self.dag.get_task("validate_gold").env)
