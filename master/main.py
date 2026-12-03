
import socket
import threading
import time
import queue
from datetime import datetime, timezone

from common.config import (
    MASTER_HOST,
    MASTER_PORT,
    MIN_WORKERS,
    MIN_BATCH_SIZE,
    MAX_BATCH_SIZE,
    DEFAULT_BATCH_SIZE,
    MAX_CPU_THRESHOLD,
    MAX_TASK_RETRIES,
    DATASET_DIR,
    METADATA_FILE,
    DEFAULT_SEARCH_TERM,
    WORKER_COUNT_OPTIONS,
)

from common.protocol import send_message, receive_message
from master.task_manager import create_task_queue
from master.evaluation import persist_job_report


# ==========================================
# DATA MASTER
# ==========================================

connected_workers = {}

workers_lock = threading.Lock()
task_lock = threading.Lock()

task_queue = None
total_tasks = 0
completed_count = 0

results = []
completed_task_ids = set()
in_flight = {}
task_retries = {}

completion_announced = False
job_state = "waiting_workers"
search_term = DEFAULT_SEARCH_TERM

# ==========================================
# JOB PERFORMANCE METRICS
# ==========================================

job_start_time = None
job_end_time = None
job_started_at = None
load_balancing_mode = "dynamic"

# Jumlah hasil valid yang diterima dari setiap Worker.
worker_completed_counts = {}
worker_metrics = {}
recovery_started_at = {}
recovery_times = []

# ==========================================
# WORKER METRICS
# ==========================================

def update_worker_metrics(worker_id, message):
    """
    Memperbarui informasi kapasitas dan performa Worker.
    """

    with workers_lock:

        worker = connected_workers.get(worker_id)

        if worker is None:
            return

        process_count = message.get("process_count", 2)
        cpu_percent = message.get("cpu_percent")
        memory_percent = message.get("memory_percent")

        try:
            process_count = max(1, int(process_count))
        except (TypeError, ValueError):
            process_count = 2

        worker["process_count"] = process_count

        if cpu_percent is not None:
            worker["cpu_percent"] = max(
                0, min(100, float(cpu_percent))
            )

        if memory_percent is not None:
            worker["memory_percent"] = max(
                0, min(100, float(memory_percent))
            )

        metric_record = worker_metrics.setdefault(worker_id, {
            "assigned_tasks": 0,
            "completed_tasks": 0,
            "cpu_samples": [],
            "memory_samples": [],
        })
        if cpu_percent is not None:
            metric_record["cpu_samples"].append(worker["cpu_percent"])
        if memory_percent is not None:
            metric_record["memory_samples"].append(worker["memory_percent"])

        # Menghitung kecepatan pemrosesan batch terakhir.
        duration = message.get("last_batch_duration", 0)
        batch_count = message.get("last_batch_count", 0)

        try:
            duration = float(duration)
            batch_count = int(batch_count)
        except (TypeError, ValueError):
            duration = 0
            batch_count = 0

        if duration > 0 and batch_count > 0:

            throughput = batch_count / duration

            previous = worker.get("throughput", 0)

            if previous <= 0:
                worker["throughput"] = throughput
            else:
                # Exponential Moving Average.
                worker["throughput"] = (
                    0.7 * previous + 0.3 * throughput
                )


# ==========================================
# DYNAMIC LOAD BALANCING
# ==========================================


def calculate_batch_size(worker_id):
    """
    Menentukan ukuran batch berdasarkan kapasitas Worker:
    jumlah proses, CPU, RAM, dan throughput.
    """

    if load_balancing_mode == "static":
        return DEFAULT_BATCH_SIZE

    with workers_lock:

        worker = connected_workers.get(worker_id)

        if worker is None:
            return DEFAULT_BATCH_SIZE

        process_count = worker.get("process_count", 2)
        cpu_percent = worker.get("cpu_percent")
        memory_percent = worker.get("memory_percent")
        throughput = worker.get("throughput", 0)

        worker_speeds = [
            item.get("throughput", 0)
            for item in connected_workers.values()
            if item.get("throughput", 0) > 0
        ]

    batch_size = process_count * 2

    # Penyesuaian penggunaan CPU.
    if cpu_percent is not None:

        if cpu_percent >= MAX_CPU_THRESHOLD:
            batch_size = max(MIN_BATCH_SIZE, batch_size // 2)

        elif cpu_percent < 50:
            batch_size += process_count

    # Penyesuaian penggunaan RAM.
    if memory_percent is not None:

        if memory_percent >= 90:
            batch_size = max(MIN_BATCH_SIZE, batch_size // 2)

        elif memory_percent >= 80:
            batch_size = max(MIN_BATCH_SIZE, batch_size - 1)

    # Penyesuaian berdasarkan throughput relatif.
    if throughput > 0 and worker_speeds:

        average_speed = sum(worker_speeds) / len(worker_speeds)

        if average_speed > 0:

            if throughput > average_speed * 1.2:
                batch_size += 2

            elif throughput < average_speed * 0.8:
                batch_size -= 1

    return max(
        MIN_BATCH_SIZE,
        min(MAX_BATCH_SIZE, batch_size)
    )


# ==========================================
# TASK MANAGEMENT
# ==========================================

def assign_tasks(worker_id, batch_size):
    """
    Mengambil tugas dari antrean dan mencatat
    tugas yang sedang dikerjakan Worker.
    """

    assigned = []

    with task_lock:

        for _ in range(batch_size):

            try:
                task = task_queue.get_nowait()
            except queue.Empty:
                break

            task_id = task["task_id"]

            in_flight[task_id] = {
                "task": task,
                "worker_id": worker_id,
                "assigned_at": time.time(),
            }

            assigned.append(task)

    if assigned:
        with workers_lock:
            metric_record = worker_metrics.setdefault(worker_id, {
                "assigned_tasks": 0,
                "completed_tasks": 0,
                "cpu_samples": [],
                "memory_samples": [],
            })
            metric_record["assigned_tasks"] += len(assigned)

    return assigned


def requeue_worker_tasks(worker_id):
    """
    Mengembalikan tugas yang belum selesai
    ketika Worker terputus.
    """

    returned_count = 0

    with task_lock:

        worker = connected_workers.get(worker_id)

        if worker is None:
            return 0

        assigned_ids = list(worker["assigned_tasks"])

        for task_id in assigned_ids:

            assignment = in_flight.get(task_id)

            if assignment is None:
                continue

            if assignment["worker_id"] != worker_id:
                continue

            if task_id in completed_task_ids:
                continue

            task_queue.put(assignment["task"])
            in_flight.pop(task_id, None)
            recovery_started_at.setdefault(task_id, time.perf_counter())

            returned_count += 1

    return returned_count


# ==========================================
# MASTER CONSOLE
# ==========================================

def master_console():
    global task_queue, total_tasks
    global job_state
    global job_start_time, job_end_time, job_started_at
    global worker_completed_counts, load_balancing_mode
    global search_term

    print(
        "Perintah master: list | start [dynamic|static] | "
        "search KATA | simulate-failure WORKER-ID | new | close"
    )

    while True:
        try:
            command = input("MASTER> ").strip().split()
        except EOFError:
            return

        if not command:
            continue

        action = command[0].lower()

        if action == "list" and len(command) == 1:
            with workers_lock:
                workers = list(connected_workers.items())
                current_state = job_state

            print(f"Worker terhubung: {len(workers)}/{MIN_WORKERS}")
            for worker_id, worker in workers:
                address = worker["address"]
                print(
                    f"{worker_id} - {address[0]}:{address[1]}"
                )

            print(f"Status job: {current_state}")
            if (
                len(workers) >= MIN_WORKERS
                and current_state == "ready"
            ):
                print("Target terpenuhi. Ketik 'start' untuk menjalankan tugas.")

        elif action == "start" and len(command) in (1, 2):
            requested_mode = command[1].lower() if len(command) == 2 else "dynamic"
            if requested_mode not in ("dynamic", "static"):
                print("Mode harus 'dynamic' atau 'static'.")
                continue

            with workers_lock:
                worker_count = len(connected_workers)

                if job_state == "running":
                    message = "Pemrosesan sudah dimulai."
                elif job_state == "completed":
                    message = "Job selesai. Pilih 'new' atau 'close'."
                elif job_state == "shutting_down":
                    message = "Master sedang ditutup."
                elif worker_count < MIN_WORKERS:
                    message = (
                        f"Target Worker belum terpenuhi "
                        f"({worker_count}/{MIN_WORKERS})."
                    )
                else:
                    job_state = "running"
                    load_balancing_mode = requested_mode
                    job_start_time = time.perf_counter()
                    job_end_time = None
                    job_started_at = datetime.now(timezone.utc)

                    # Siapkan penghitung hasil untuk setiap Worker.
                    worker_completed_counts = {
                        wid: 0 for wid in connected_workers
                    }

                    message = (
                        f"Pemrosesan dimulai dengan mode {load_balancing_mode}."
                    )

            print(message)

        elif action == "search" and len(command) == 2:
            requested_search_term = command[1]
            with workers_lock:
                current_state = job_state

            if current_state not in ("waiting_workers", "ready"):
                print(
                    "Kata pencarian hanya bisa diubah sebelum job dimulai. "
                    "Jika job selesai, ketik 'new' terlebih dahulu."
                )
                continue

            next_task_queue, next_total_tasks = create_task_queue(
                limit=1000,
                search_term=requested_search_term,
            )
            with task_lock:
                task_queue = next_task_queue
                total_tasks = next_total_tasks
                search_term = requested_search_term

            print(f"Kata pencarian job ini: '{search_term}'.")

        elif action == "simulate-failure" and len(command) == 2:
            worker_id = command[1]
            with workers_lock:
                worker = connected_workers.get(worker_id)
                connection = worker["connection"] if worker else None

            if connection is None:
                print(f"Worker tidak ditemukan: {worker_id}")
                continue

            print(
                f"[SIMULASI] Memutus koneksi {worker_id}; "
                "tugas yang belum selesai akan dimasukkan kembali."
            )
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError as error:
                print(f"Koneksi sudah terputus: {error}")
            finally:
                connection.close()

        elif action == "new" and len(command) == 1:
            with workers_lock:
                can_start_new_job = job_state == "completed"

            if not can_start_new_job:
                print("Pilih 'new' hanya setelah job selesai.")
                continue

            start_new_job()

        elif action == "close" and len(command) == 1:
            with workers_lock:
                if job_state == "completed":
                    job_state = "shutting_down"
                    message = "Master ditutup; Worker akan diberi tahu."
                    should_exit = True
                else:
                    message = "Pilih 'close' setelah job selesai."
                    should_exit = False

            print(message)
            if should_exit:
                return

        else:
            print(
                "Perintah tidak dikenal. Gunakan: "
                "list | start [dynamic|static] | "
                "search KATA | simulate-failure WORKER-ID | new | close"
            )


def start_new_job():
    global task_queue
    global total_tasks
    global completed_count
    global completion_announced
    global job_state
    global job_start_time, job_end_time, job_started_at
    global worker_completed_counts, worker_metrics
    global recovery_started_at, recovery_times
    global search_term

    next_task_queue, next_total_tasks = create_task_queue(
        limit=1000,
        search_term=search_term,
    )

    with task_lock:
        task_queue = next_task_queue
        total_tasks = next_total_tasks
        completed_count = 0
        results.clear()
        completed_task_ids.clear()
        in_flight.clear()
        task_retries.clear()
        recovery_started_at.clear()
        recovery_times.clear()
        worker_completed_counts = {}
        completion_announced = False
        job_start_time = None
        job_end_time = None
        job_started_at = None

    with workers_lock:
        worker_metrics = {}
        worker_count = len(connected_workers)
        if worker_count >= MIN_WORKERS:
            job_state = "ready"
        else:
            job_state = "waiting_workers"

    print("Dataset yang sama siap diproses kembali.")
    if worker_count >= MIN_WORKERS:
        print("Ketik 'start' jika sudah siap menjalankan job baru.")
    else:
        print(
            f"Menunggu Worker: {worker_count}/{MIN_WORKERS} "
            "sebelum job baru dapat dimulai."
        )


def finalize_job():
    global job_end_time

    if job_end_time is None:
        job_end_time = time.perf_counter()

    ended_at = datetime.now(timezone.utc)
    duration = max(0, job_end_time - job_start_time) if job_start_time else 0

    with task_lock:
        job_results = list(results)
        recovery_events = [dict(event) for event in recovery_times]
        completed_counts = dict(worker_completed_counts)

    with workers_lock:
        metric_snapshot = {
            worker_id: {
                **metrics,
                "completed_tasks": completed_counts.get(worker_id, 0),
                "cpu_samples": list(metrics["cpu_samples"]),
                "memory_samples": list(metrics["memory_samples"]),
            }
            for worker_id, metrics in worker_metrics.items()
        }

    try:
        summary_path, graph_path = persist_job_report(
            job_results,
            metric_snapshot,
            job_started_at,
            ended_at,
            duration,
            load_balancing_mode,
            recovery_events,
        )
    except (ImportError, OSError) as error:
        print(f"[REPORT ERROR] Gagal menyimpan laporan evaluasi: {error}")
        return

    print(f"[REPORT] JSON/CSV tersimpan: {summary_path}")
    print(f"[REPORT] Grafik tersimpan: {graph_path}")


def get_master_ipv4_addresses():
    addresses = set()

    try:
        interfaces = socket.getaddrinfo(
            socket.gethostname(),
            None,
            socket.AF_INET,
        )
    except socket.gaierror as error:
        print(f"Tidak dapat mendeteksi IP Master: {error}")
    else:
        addresses.update(
            address[4][0]
            for address in interfaces
            if not address[4][0].startswith(("127.", "169.254."))
        )

    routed_address = None
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as route_socket:
            route_socket.connect(("8.8.8.8", 80))
            routed_address = route_socket.getsockname()[0]
    except OSError as error:
        if not addresses:
            print(f"Tidak dapat menentukan IP jaringan aktif: {error}")

    if routed_address and not routed_address.startswith(("127.", "169.254.")):
        addresses.add(routed_address)

    if routed_address in addresses:
        return [routed_address] + sorted(addresses - {routed_address})

    return sorted(addresses)


def choose_worker_target():
    choices = ", ".join(str(count) for count in WORKER_COUNT_OPTIONS)
    print(f"Pilihan target jumlah Worker: {choices}")

    while True:
        choice = input("Pilih jumlah Worker: ").strip()

        try:
            worker_target = int(choice)
        except ValueError:
            print(f"Masukkan salah satu pilihan: {choices}.")
            continue

        if worker_target in WORKER_COUNT_OPTIONS:
            return worker_target

        print(f"Masukkan salah satu pilihan: {choices}.")


# ==========================================
# HANDLE WORKER
# ==========================================

def handle_worker(connection, address):

    global completed_count
    global completion_announced
    global job_state

    worker_id = None

    try:

        print(f"\nKoneksi masuk dari {address}")

        registration = receive_message(connection)

        if not registration or registration.get("type") != "register":
            print("Registrasi tidak valid.")
            return

        worker_id = registration.get("worker_id")

        if not worker_id:
            print("Worker ID tidak ditemukan.")
            return

        with workers_lock:

            connected_workers[worker_id] = {
                "address": address,
                "connection": connection,
                "process_count": 2,
                "cpu_percent": None,
                "memory_percent": None,
                "throughput": 0,
                "assigned_tasks": set(),
            }
            worker_metrics.setdefault(worker_id, {
                "assigned_tasks": 0,
                "completed_tasks": 0,
                "cpu_samples": [],
                "memory_samples": [],
            })

            worker_count = len(connected_workers)
            target_reached_now = (
                worker_count >= MIN_WORKERS
                and job_state == "waiting_workers"
            )
            if target_reached_now:
                job_state = "ready"

        print(f"Worker terdaftar: {worker_id}")
        print(f"Worker terhubung: {worker_count}/{MIN_WORKERS}")
        if target_reached_now:
            print(
                "[READY] Target Worker terpenuhi. "
                "Ketik 'start' di konsol Master untuk menjalankan tugas."
            )

        send_message(connection, {
            "type": "registered",
            "status": "success",
        })

        while True:

            message = receive_message(connection)

            if message is None:
                break

            message_type = message.get("type")

            # ----------------------------------
            # REQUEST BATCH
            # ----------------------------------

            if message_type == "request_batch":

                update_worker_metrics(worker_id, message)

                with workers_lock:
                    current_state = job_state

                if current_state == "shutting_down":
                    send_message(connection, {
                        "type": "shutdown",
                    })
                    break

                if current_state == "completed":
                    send_message(connection, {
                        "type": "job_complete",
                    })
                    continue

                if current_state == "waiting_workers":

                    send_message(connection, {
                        "type": "wait_workers",
                        "message": "Menunggu Worker lainnya",
                    })

                    continue

                if current_state != "running":
                    send_message(connection, {
                        "type": "wait_start",
                        "message": "Menunggu perintah start dari Master",
                    })
                    continue

                batch_size = calculate_batch_size(worker_id)

                batch = assign_tasks(worker_id, batch_size)

                if batch:

                    with workers_lock:

                        worker = connected_workers.get(worker_id)

                        if worker:
                            for task in batch:
                                worker["assigned_tasks"].add(
                                    task["task_id"]
                                )

                    send_message(connection, {
                        "type": "task_batch",
                        "tasks": batch,
                        "batch_size": len(batch),
                    })

                    print(
                        f"[LOAD BALANCING] {worker_id} "
                        f"menerima {len(batch)} tugas "
                        f"(CPU: "
                        f"{connected_workers[worker_id]['cpu_percent']})"
                    )

                else:

                    with task_lock:

                        pending_count = len(in_flight)

                        all_completed = (
                            completed_count >= total_tasks
                        )
                        announce_completion = (
                            all_completed and not completion_announced
                        )
                        if announce_completion:
                            completion_announced = True

                    if all_completed:

                        with workers_lock:
                            if job_state == "running":
                                job_state = "completed"

                        send_message(connection, {
                            "type": "job_complete",
                        })

                        if announce_completion:
                            print("\n===================================")
                            print("SELURUH TUGAS BERHASIL DIPROSES")
                            print("===================================")
                            print(f"Total hasil: {len(results)}")
                            print(
                                "Ketik 'new' untuk mengulang dataset "
                                "atau 'close' untuk menutup program."
                            )

                    elif pending_count > 0:

                        send_message(connection, {
                            "type": "wait",
                            "message": "Menunggu tugas Worker lain selesai",
                        })

                    else:

                        send_message(connection, {
                            "type": "no_task",
                        })

            # ----------------------------------
            # RESULT BATCH
            # ----------------------------------

            elif message_type == "result_batch":

                batch_results = message.get("results", [])
                accepted_count = 0
                retry_count = 0

                with task_lock:

                    for result in batch_results:

                        task_id = result.get("document_id")

                        if not task_id:
                            continue

                        if task_id in completed_task_ids:
                            continue

                        assignment = in_flight.get(task_id)

                        # Hasil harus berasal dari Worker
                        # yang menerima tugas tersebut.
                        if (
                            assignment is None
                            or assignment["worker_id"] != worker_id
                        ):
                            continue

                        in_flight.pop(task_id, None)

                        status = result.get("status")

                        if status == "failed":

                            attempts = task_retries.get(task_id, 0) + 1
                            task_retries[task_id] = attempts

                            if attempts <= MAX_TASK_RETRIES:

                                task_queue.put(
                                    assignment["task"]
                                )

                                retry_count += 1
                                continue

                        completed_task_ids.add(task_id)
                        results.append(result)
                        completed_count += 1
                        accepted_count += 1
                        worker_completed_counts[worker_id] = (
                            worker_completed_counts.get(worker_id, 0) + 1)
                        recovery_started = recovery_started_at.pop(task_id, None)
                        if recovery_started is not None and status != "failed":
                            recovery_times.append({
                                "task_id": task_id,
                                "duration_seconds": (
                                    time.perf_counter() - recovery_started
                                ),
                            })

                    current_completed = completed_count

                    all_completed = (
                        completed_count >= total_tasks
                    )
                    announce_completion = (
                        all_completed and not completion_announced
                    )
                    if announce_completion:
                        completion_announced = True

                if all_completed:
                    with workers_lock:
                        job_state = "completed"

                with workers_lock:

                    worker = connected_workers.get(worker_id)

                    if worker:

                        for result in batch_results:

                            task_id = result.get("document_id")

                            if task_id:
                                worker["assigned_tasks"].discard(task_id)
                    if accepted_count:
                        metric_record = worker_metrics.setdefault(worker_id, {
                            "assigned_tasks": 0,
                            "completed_tasks": 0,
                            "cpu_samples": [],
                            "memory_samples": [],
                        })
                        metric_record["completed_tasks"] += accepted_count

                print(
                    f"[RESULT] {worker_id} mengirim "
                    f"{accepted_count} hasil "
                    f"({current_completed}/{total_tasks})"
                )

                if retry_count:
                    print(
                        f"[RETRY] {retry_count} tugas "
                        f"dimasukkan kembali ke antrean."
                    )

                send_message(connection, {
                    "type": "ack_batch",
                    "status": "success",
                })

                if announce_completion:
                    finalize_job()

                    print("\n===================================")
                    print("SELURUH TUGAS BERHASIL DIPROSES")
                    print("===================================")
                    print(f"Total hasil: {len(results)}")
                    print(
                        "Ketik 'new' untuk mengulang dataset "
                        "atau 'close' untuk menutup program."
                    )

            # ----------------------------------
            # HEARTBEAT
            # ----------------------------------

            elif message_type == "heartbeat":

                send_message(connection, {
                    "type": "heartbeat_ack",
                    "status": "alive",
                })

            else:

                print(f"Pesan tidak dikenal: {message}")

    except (ConnectionError, OSError) as error:

        print(
            f"Koneksi Worker {worker_id} terputus: {error}"
        )

    finally:

        if worker_id:

            returned = requeue_worker_tasks(worker_id)

            with workers_lock:
                connected_workers.pop(worker_id, None)
                worker_count = len(connected_workers)
                if worker_count < MIN_WORKERS and job_state == "ready":
                    job_state = "waiting_workers"

            if returned:
                print(
                    f"[RECOVERY] {returned} tugas "
                    f"dikembalikan dari {worker_id}."
                )

            print(f"Worker {worker_id} terputus.")
            print(f"Worker terhubung: {worker_count}/{MIN_WORKERS}")

        connection.close()


# ==========================================
# START MASTER
# ==========================================

def start_master(worker_target=None):

    global MIN_WORKERS
    global task_queue
    global total_tasks
    global completed_count
    global completion_announced
    global job_state
    global job_start_time, job_end_time, job_started_at
    global worker_metrics, recovery_started_at, recovery_times
    global search_term

    completed_count = 0
    completion_announced = False
    job_state = "waiting_workers"
    job_start_time = None
    job_end_time = None
    job_started_at = None
    search_term = DEFAULT_SEARCH_TERM
    worker_metrics = {}
    recovery_started_at = {}
    recovery_times = []

    results.clear()
    completed_task_ids.clear()
    in_flight.clear()
    task_retries.clear()
    with workers_lock:
        connected_workers.clear()

    print("\n" + "=" * 45)
    print(" DISTRIBUTED FILE PROCESSING - MASTER")
    print("=" * 45)

    print(f"Alamat listen: {MASTER_HOST}:{MASTER_PORT}")
    master_addresses = get_master_ipv4_addresses()
    if master_addresses:
        print(f"IP Master utama untuk Worker: {master_addresses[0]}")
        if len(master_addresses) > 1:
            print("IP lokal lain:")
            for address in master_addresses[1:]:
                print(f"  {address}")
    else:
        print("IP Master tidak terdeteksi; Worker lokal dapat memakai 127.0.0.1.")

    print(f"Dataset yang diproses: {DATASET_DIR}")
    print(f"Metadata: {METADATA_FILE}")
    print(
        "Proses: analisis kata, frekuensi 10 kata teratas, "
        f"dan pencarian '{search_term}'."
    )

    task_queue, total_tasks = create_task_queue(
        limit=1000,
        search_term=search_term,
    )

    if worker_target is None:
        worker_target = choose_worker_target()
    elif worker_target not in WORKER_COUNT_OPTIONS:
        choices = ", ".join(str(count) for count in WORKER_COUNT_OPTIONS)
        raise ValueError(
            f"Target Worker harus salah satu dari: {choices}."
        )

    MIN_WORKERS = worker_target
    print(f"\nTarget Worker dipilih: {MIN_WORKERS}")

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
        server.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_EXCLUSIVEADDRUSE,
            1,
        )
    else:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((MASTER_HOST, MASTER_PORT))
    server.listen(10)
    server.settimeout(1.0)

    print(f"Master berjalan pada port {MASTER_PORT}")
    print(
        f"Menunggu {MIN_WORKERS} Worker atau lebih. "
        "Tugas tidak berjalan otomatis."
    )

    threading.Thread(
        target=master_console,
        daemon=True,
    ).start()

    try:

        while True:

            with workers_lock:
                shutting_down = job_state == "shutting_down"
                no_connected_workers = not connected_workers

            if shutting_down and no_connected_workers:
                break

            try:
                connection, address = server.accept()
            except socket.timeout:
                continue

            with workers_lock:
                shutting_down = job_state == "shutting_down"

            if shutting_down:
                send_message(connection, {"type": "shutdown"})
                connection.close()
                continue

            thread = threading.Thread(
                target=handle_worker,
                args=(connection, address),
                daemon=True,
            )

            thread.start()

    except KeyboardInterrupt:

        print("\nMaster dihentikan.")

    finally:

        server.close()


if __name__ == "__main__":
    start_master()
