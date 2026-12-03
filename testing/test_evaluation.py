import csv
import json
import queue
import tempfile
import unittest
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from master import evaluation
from master import main as master_main
from master import task_manager
from worker import main as worker_main


class EvaluationTests(unittest.TestCase):
    def test_task_queue_uses_requested_search_term(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            metadata_file = Path(temporary_directory) / "metadata.csv"
            metadata_file.write_text(
                "document_id,filename,category\nDOC-1,one.txt,test\n",
                encoding="utf-8",
            )
            with patch.object(task_manager, "METADATA_FILE", metadata_file):
                tasks, total = task_manager.create_task_queue(
                    search_term="astronomy"
                )

        self.assertEqual(total, 1)
        self.assertEqual(tasks.get_nowait()["search_term"], "astronomy")

    def test_master_console_sets_search_term_for_queued_job(self):
        next_task_queue = queue.Queue()
        with (
            patch("builtins.input", side_effect=["search astronomy", EOFError]),
            patch.object(
                master_main,
                "create_task_queue",
                return_value=(next_task_queue, 1),
            ) as create_queue,
            patch.object(master_main, "task_queue", queue.Queue()),
            patch.object(master_main, "total_tasks", 0),
            patch.object(master_main, "search_term", "computer"),
            patch.object(master_main, "job_state", "ready"),
        ):
            master_main.master_console()

            self.assertIs(master_main.task_queue, next_task_queue)
            self.assertEqual(master_main.total_tasks, 1)
            self.assertEqual(master_main.search_term, "astronomy")
            create_queue.assert_called_once_with(
                limit=1000,
                search_term="astronomy",
            )

    def test_job_report_saves_complete_global_frequency_and_worker_metrics(self):
        results = [
            {
                "document_id": "DOC-1",
                "filename": "one.txt",
                "category": "tech",
                "status": "success",
                "word_count": 4,
                "search_term": "computer",
                "search_count": 1,
                "word_frequency": {"computer": 1, "shared": 3},
            },
            {
                "document_id": "DOC-2",
                "filename": "two.txt",
                "category": "tech",
                "status": "success",
                "word_count": 3,
                "search_term": "computer",
                "search_count": 0,
                "word_frequency": {"shared": 2, "another": 1},
            },
        ]
        worker_metrics = {
            "worker-1": {
                "assigned_tasks": 2,
                "completed_tasks": 2,
                "cpu_samples": [20, 40],
                "memory_samples": [50, 70],
            },
        }

        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            with (
                patch.object(evaluation, "OUTPUT_DIR", root / "output"),
                patch.object(evaluation, "GRAPH_DIR", root / "graphs"),
                patch.object(evaluation, "_plot_worker_metrics"),
            ):
                summary_path, graph_path = evaluation.persist_job_report(
                    results,
                    worker_metrics,
                    datetime.now(timezone.utc),
                    datetime.now(timezone.utc),
                    2.0,
                    "dynamic",
                    [{"task_id": "DOC-2", "duration_seconds": 1.5}],
                )

            with open(summary_path, encoding="utf-8") as summary_file:
                summary = json.load(summary_file)
            self.assertEqual(
                summary["global_word_frequency"],
                {"shared": 5, "computer": 1, "another": 1},
            )
            self.assertEqual(summary["recovery"]["average_seconds"], 1.5)
            self.assertEqual(summary["worker_metrics"][0]["assigned_tasks"], 2)
            self.assertTrue((root / "output" / summary_path.name).exists())
            self.assertEqual(graph_path, root / "graphs" / graph_path.name)

            with open(
                root / "output" / summary_path.name.replace(
                    "_summary.json", "_word_frequency.csv"
                ),
                encoding="utf-8-sig",
                newline="",
            ) as frequency_file:
                rows = list(csv.DictReader(frequency_file))
            self.assertEqual(
                {row["word"]: int(row["frequency"]) for row in rows},
                dict(Counter({"shared": 5, "computer": 1, "another": 1})),
            )

    def test_worker_returns_full_per_document_frequency(self):
        words = ["word" + str(index) for index in range(12)]
        content = " ".join(words + ["word0", "word0"])

        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            (root / "sample.txt").write_text(content, encoding="utf-8")
            with patch.object(worker_main, "DATASET_DIR", root):
                result = worker_main.process_document(
                    {
                        "document_id": "DOC-1",
                        "filename": "sample.txt",
                        "category": "test",
                    }
                )

        self.assertEqual(result["word_frequency"]["word0"], 3)
        self.assertEqual(len(result["word_frequency"]), 12)

    def test_benchmark_calculates_speedup_and_efficiency(self):
        rows = [
            {
                "workers": 1,
                "documents": 10,
                "execution_time": 2.0,
                "throughput": 5.0,
                "average_cpu_percent": 20.0,
                "average_memory_percent": 40.0,
            },
            {
                "workers": 2,
                "documents": 10,
                "execution_time": 1.0,
                "throughput": 10.0,
                "average_cpu_percent": 45.0,
                "average_memory_percent": 42.0,
            },
        ]

        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            with (
                patch.object(evaluation, "OUTPUT_DIR", root / "output"),
                patch.object(evaluation, "GRAPH_DIR", root / "graphs"),
                patch.object(evaluation, "_plot_benchmark"),
            ):
                csv_path, json_path, graph_path = (
                    evaluation.persist_benchmark_report(rows, 2.0, 10)
                )

            self.assertEqual(rows[0]["speedup"], 1.0)
            self.assertEqual(rows[1]["speedup"], 2.0)
            self.assertEqual(rows[1]["efficiency"], 1.0)
            self.assertTrue(csv_path.exists())
            self.assertTrue(json_path.exists())
            self.assertFalse(graph_path.exists())

    def test_worker_disconnect_requeues_in_flight_tasks(self):
        task = {"task_id": "DOC-1"}
        task_queue = queue.Queue()

        with (
            patch.object(master_main, "task_queue", task_queue),
            patch.dict(master_main.connected_workers, {
                "worker-1": {"assigned_tasks": {"DOC-1"}},
            }, clear=True),
            patch.dict(master_main.in_flight, {
                "DOC-1": {"task": task, "worker_id": "worker-1"},
            }, clear=True),
            patch.dict(master_main.recovery_started_at, {}, clear=True),
        ):
            returned = master_main.requeue_worker_tasks("worker-1")

            self.assertEqual(returned, 1)
            self.assertEqual(task_queue.get_nowait(), task)
            self.assertNotIn("DOC-1", master_main.in_flight)
            self.assertIn("DOC-1", master_main.recovery_started_at)

    def test_static_mode_uses_fixed_batch_size(self):
        with (
            patch.object(master_main, "load_balancing_mode", "static"),
            patch.object(master_main, "DEFAULT_BATCH_SIZE", 3),
        ):
            self.assertEqual(master_main.calculate_batch_size("worker-1"), 3)

    def test_master_console_start_transitions_job_to_running(self):
        worker = {
            "address": ("127.0.0.1", 5001),
            "connection": object(),
        }
        with (
            patch("builtins.input", side_effect=["start", EOFError]),
            patch.object(master_main, "MIN_WORKERS", 1),
            patch.object(master_main, "job_state", "ready"),
            patch.object(master_main, "job_start_time", None),
            patch.object(master_main, "job_end_time", None),
            patch.object(master_main, "job_started_at", None),
            patch.object(master_main, "worker_completed_counts", {}),
            patch.object(master_main, "load_balancing_mode", "dynamic"),
            patch.dict(master_main.connected_workers, {"worker-1": worker}, clear=True),
        ):
            master_main.master_console()

            self.assertEqual(master_main.job_state, "running")
            self.assertIsNotNone(master_main.job_start_time)

    def test_job_report_generates_worker_graph(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            now = datetime.now(timezone.utc)
            with (
                patch.object(evaluation, "OUTPUT_DIR", root / "output"),
                patch.object(evaluation, "GRAPH_DIR", root / "graphs"),
            ):
                _, graph_path = evaluation.persist_job_report(
                    [],
                    {
                        "worker-1": {
                            "assigned_tasks": 1,
                            "completed_tasks": 1,
                            "cpu_samples": [20],
                            "memory_samples": [40],
                        },
                    },
                    now,
                    now,
                    1.0,
                    "static",
                    [],
                )

            self.assertTrue(graph_path.exists())


if __name__ == "__main__":
    unittest.main()
