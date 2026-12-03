import argparse
import multiprocessing
import threading
import time
from functools import partial

import psutil

from common.config import WORKER_COUNT_OPTIONS
from master.evaluation import persist_benchmark_report
from worker.main import load_metadata, process_document


class ResourceMonitor:
    def __init__(self):
        self._stop = threading.Event()
        self._samples = []
        self._thread = threading.Thread(target=self._sample, daemon=True)

    def _sample(self):
        while not self._stop.is_set():
            self._samples.append((
                psutil.cpu_percent(interval=None),
                psutil.virtual_memory().percent,
            ))
            self._stop.wait(0.2)

    def __enter__(self):
        psutil.cpu_percent(interval=None)
        self._thread.start()
        return self

    def __exit__(self, exception_type, exception, traceback):
        self._stop.set()
        self._thread.join()

    def averages(self):
        if not self._samples:
            return 0.0, psutil.virtual_memory().percent
        return (
            sum(sample[0] for sample in self._samples) / len(self._samples),
            sum(sample[1] for sample in self._samples) / len(self._samples),
        )


def _measure(processing):
    with ResourceMonitor() as monitor:
        started = time.perf_counter()
        result_count = processing()
        duration = time.perf_counter() - started
    average_cpu, average_memory = monitor.averages()
    return {
        "documents": result_count,
        "execution_time": duration,
        "throughput": result_count / duration if duration else 0,
        "average_cpu_percent": average_cpu,
        "average_memory_percent": average_memory,
    }


def run_benchmark(limit=10000, worker_counts=WORKER_COUNT_OPTIONS):
    if limit <= 0:
        raise ValueError("Limit dokumen harus lebih dari 0.")
    if not worker_counts:
        raise ValueError("Daftar worker tidak boleh kosong.")
    invalid_counts = set(worker_counts) - set(WORKER_COUNT_OPTIONS)
    if invalid_counts:
        raise ValueError(
            "Jumlah worker harus dipilih dari "
            f"{', '.join(map(str, WORKER_COUNT_OPTIONS))}."
        )

    documents = load_metadata()[:limit]
    if not documents:
        raise ValueError("Dataset tidak memiliki dokumen untuk diproses.")

    process_document_with_search = partial(
        process_document,
        search_term="computer",
    )

    def process_sequentially():
        for document in documents:
            process_document_with_search(document)
        return len(documents)

    baseline = _measure(process_sequentially)
    rows = []

    for worker_count in worker_counts:
        print(
            f"Benchmark {worker_count} worker "
            f"({len(documents)} dokumen)..."
        )

        if worker_count == 1:
            measurement = dict(baseline)
        else:
            def process_with_pool():
                with multiprocessing.Pool(processes=worker_count) as pool:
                    return len(
                        pool.map(process_document_with_search, documents)
                    )

            measurement = _measure(process_with_pool)

        rows.append({
            "workers": worker_count,
            **measurement,
        })

    paths = persist_benchmark_report(
        rows,
        baseline["execution_time"],
        len(documents),
    )
    print("\n===== BENCHMARK SELESAI =====")
    print(f"Baseline sequential: {baseline['execution_time']:.4f} detik")
    for row in rows:
        print(
            f"{row['workers']} worker: {row['execution_time']:.4f} detik | "
            f"speedup {row['speedup']:.2f}x | "
            f"efisiensi {row['efficiency'] * 100:.2f}% | "
            f"throughput {row['throughput']:.2f} dokumen/detik"
        )
    print("Berkas hasil:")
    for path in paths:
        print(f"  {path}")
    print(
        "Catatan: worker benchmark ini adalah proses lokal, bukan node fisik "
        "terdistribusi."
    )
    return baseline, rows


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Benchmark pemrosesan dokumen sequential dan multiprocessing "
            "lokal."
        )
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=10000,
        help="Jumlah dokumen yang diukur (default: 10000).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        nargs="+",
        choices=WORKER_COUNT_OPTIONS,
        default=list(WORKER_COUNT_OPTIONS),
        help="Jumlah worker proses lokal (default: 1 2 4 6 9).",
    )
    arguments = parser.parse_args()
    run_benchmark(arguments.limit, arguments.workers)


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
