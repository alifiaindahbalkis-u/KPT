import csv
import json
from collections import Counter
from datetime import datetime, timezone

from common.config import BASE_DIR


RESULTS_DIR = BASE_DIR / "results"
OUTPUT_DIR = RESULTS_DIR / "output"
GRAPH_DIR = RESULTS_DIR / "graphs"


def _safe_average(values):
    return sum(values) / len(values) if values else None


def _write_csv(path, fieldnames, rows):
    with open(path, "w", encoding="utf-8-sig", newline="") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def persist_job_report(
    results,
    worker_metrics,
    started_at,
    ended_at,
    duration,
    balancing_mode,
    recovery_times,
):
    """Write a complete, reusable evaluation bundle for one distributed job."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    GRAPH_DIR.mkdir(parents=True, exist_ok=True)

    job_id = ended_at.strftime("%Y%m%d_%H%M%S_%f")
    document_rows = [
        {
            "document_id": result.get("document_id", ""),
            "filename": result.get("filename", ""),
            "category": result.get("category", ""),
            "status": result.get("status", ""),
            "word_count": result.get("word_count", 0),
            "search_term": result.get("search_term", ""),
            "search_count": result.get("search_count", 0),
        }
        for result in results
    ]

    word_frequency = Counter()
    category_counts = Counter()
    for result in results:
        word_frequency.update(result.get("word_frequency", {}))
        category = result.get("category")
        if category:
            category_counts[category] += 1

    worker_rows = []
    for worker_id, metrics in sorted(worker_metrics.items()):
        cpu_samples = metrics.get("cpu_samples", [])
        memory_samples = metrics.get("memory_samples", [])
        worker_rows.append({
            "worker_id": worker_id,
            "assigned_tasks": metrics.get("assigned_tasks", 0),
            "completed_tasks": metrics.get("completed_tasks", 0),
            "average_cpu_percent": _safe_average(cpu_samples),
            "peak_cpu_percent": max(cpu_samples) if cpu_samples else None,
            "average_memory_percent": _safe_average(memory_samples),
            "peak_memory_percent": max(memory_samples) if memory_samples else None,
            "throughput_tasks_per_second": (
                metrics.get("completed_tasks", 0) / duration if duration > 0 else 0
            ),
        })

    status_counts = Counter(result.get("status", "unknown") for result in results)
    average_recovery = _safe_average(
        [event["duration_seconds"] for event in recovery_times]
    )
    summary = {
        "job_id": job_id,
        "started_at": started_at.isoformat() if started_at else None,
        "ended_at": ended_at.isoformat(),
        "duration_seconds": duration,
        "load_balancing_mode": balancing_mode,
        "total_tasks": len(results),
        "throughput_tasks_per_second": (
            len(results) / duration if duration > 0 else 0
        ),
        "status_counts": dict(status_counts),
        "worker_count": len(worker_rows),
        "worker_metrics": worker_rows,
        "category_counts": dict(sorted(category_counts.items())),
        "global_word_frequency": dict(word_frequency.most_common()),
        "recovery": {
            "recovered_task_count": len(recovery_times),
            "average_seconds": average_recovery,
            "maximum_seconds": max(
                (event["duration_seconds"] for event in recovery_times),
                default=None,
            ),
            "events": recovery_times,
        },
        "documents": document_rows,
    }

    summary_path = OUTPUT_DIR / f"job_{job_id}_summary.json"
    with open(summary_path, "w", encoding="utf-8") as output_file:
        json.dump(summary, output_file, ensure_ascii=False, indent=2)

    _write_csv(
        OUTPUT_DIR / f"job_{job_id}_results.csv",
        list(document_rows[0]) if document_rows else [
            "document_id", "filename", "category", "status",
            "word_count", "search_term", "search_count",
        ],
        document_rows,
    )
    frequency_rows = [
        {"word": word, "frequency": count}
        for word, count in word_frequency.most_common()
    ]
    _write_csv(
        OUTPUT_DIR / f"job_{job_id}_word_frequency.csv",
        ["word", "frequency"],
        frequency_rows,
    )
    _write_csv(
        OUTPUT_DIR / f"job_{job_id}_worker_metrics.csv",
        [
            "worker_id", "assigned_tasks", "completed_tasks",
            "average_cpu_percent", "peak_cpu_percent",
            "average_memory_percent", "peak_memory_percent",
            "throughput_tasks_per_second",
        ],
        worker_rows,
    )

    graph_path = GRAPH_DIR / f"job_{job_id}_worker_metrics.png"
    _plot_worker_metrics(worker_rows, graph_path, job_id)
    summary["graph"] = str(graph_path)
    with open(summary_path, "w", encoding="utf-8") as output_file:
        json.dump(summary, output_file, ensure_ascii=False, indent=2)
    return summary_path, graph_path


def _plot_worker_metrics(worker_rows, output_path, job_id):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    names = [row["worker_id"] for row in worker_rows]
    x_values = list(range(len(names)))
    width = 0.38
    figure, axes = plt.subplots(2, 1, figsize=(max(8, len(names) * 1.2), 8))

    axes[0].bar(
        [x - width / 2 for x in x_values],
        [row["assigned_tasks"] for row in worker_rows],
        width,
        label="Assigned",
    )
    axes[0].bar(
        [x + width / 2 for x in x_values],
        [row["completed_tasks"] for row in worker_rows],
        width,
        label="Completed",
    )
    axes[0].set_ylabel("Jumlah tugas")
    axes[0].set_title("Distribusi tugas per worker")
    axes[0].set_xticks(x_values, names, rotation=30, ha="right")
    axes[0].legend()

    axes[1].bar(
        [x - width / 2 for x in x_values],
        [row["average_cpu_percent"] or 0 for row in worker_rows],
        width,
        label="CPU rata-rata (%)",
    )
    axes[1].bar(
        [x + width / 2 for x in x_values],
        [row["average_memory_percent"] or 0 for row in worker_rows],
        width,
        label="Memori rata-rata (%)",
    )
    axes[1].set_ylabel("Pemakaian (%)")
    axes[1].set_title("Utilisasi sumber daya per worker")
    axes[1].set_xticks(x_values, names, rotation=30, ha="right")
    axes[1].legend()

    figure.suptitle(f"Metrik job {job_id}")
    figure.tight_layout()
    figure.savefig(output_path, dpi=150)
    plt.close(figure)


def persist_benchmark_report(rows, baseline_seconds, dataset_size):
    """Save benchmark measurements and a speedup/efficiency chart."""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    GRAPH_DIR.mkdir(parents=True, exist_ok=True)

    for row in rows:
        row["speedup"] = (
            baseline_seconds / row["execution_time"]
            if row["execution_time"] > 0 else 0
        )
        row["efficiency"] = row["speedup"] / row["workers"]

    job_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    csv_path = OUTPUT_DIR / f"benchmark_{job_id}.csv"
    json_path = OUTPUT_DIR / f"benchmark_{job_id}.json"
    graph_path = GRAPH_DIR / f"benchmark_{job_id}.png"

    _write_csv(
        csv_path,
        [
            "workers", "documents", "execution_time", "throughput",
            "speedup", "efficiency", "average_cpu_percent",
            "average_memory_percent",
        ],
        rows,
    )
    with open(json_path, "w", encoding="utf-8") as output_file:
        json.dump({
            "measurement_scope": "local multiprocessing benchmark; not physical nodes",
            "dataset_size": dataset_size,
            "sequential_baseline_seconds": baseline_seconds,
            "results": rows,
        }, output_file, indent=2)

    _plot_benchmark(rows, graph_path)
    return csv_path, json_path, graph_path


def _plot_benchmark(rows, output_path):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    workers = [row["workers"] for row in rows]
    figure, axes = plt.subplots(1, 2, figsize=(12, 5))
    axes[0].plot(workers, [row["speedup"] for row in rows], marker="o")
    axes[0].plot(workers, workers, linestyle="--", label="Ideal speedup")
    axes[0].set_xlabel("Worker (proses lokal)")
    axes[0].set_ylabel("Speedup")
    axes[0].set_title("Speedup")
    axes[0].legend()

    axes[1].plot(
        workers,
        [row["efficiency"] * 100 for row in rows],
        marker="o",
    )
    axes[1].set_xlabel("Worker (proses lokal)")
    axes[1].set_ylabel("Efisiensi (%)")
    axes[1].set_title("Efisiensi paralel")
    figure.tight_layout()
    figure.savefig(output_path, dpi=150)
    plt.close(figure)
