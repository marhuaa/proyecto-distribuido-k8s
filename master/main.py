import json
import os
import time
from collections import Counter
import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq-service")
TASKS_QUEUE = os.getenv("TASKS_QUEUE", "tasks_queue")
RESULTS_QUEUE = os.getenv("RESULTS_QUEUE", "results_queue")
TOTAL_DOCS = int(os.getenv("TOTAL_DOCS", "20000"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "200"))


def connect_rabbitmq():
    while True:
        try:
            params = pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                heartbeat=60,
                blocked_connection_timeout=300,
            )
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            print(f"[MASTER] Esperando a RabbitMQ en {RABBITMQ_HOST}...", flush=True)
            time.sleep(2)


def main():
    connection = connect_rabbitmq()
    channel = connection.channel()

    channel.queue_declare(queue=TASKS_QUEUE, durable=True)
    channel.queue_declare(queue=RESULTS_QUEUE, durable=True)

    # Limpiar colas antes de iniciar una nueva corrida limpia
    channel.queue_purge(queue=TASKS_QUEUE)
    channel.queue_purge(queue=RESULTS_QUEUE)

    # 1. Particionar en lotes (chunks)
    tasks = []
    task_id = 1
    for start_id in range(1, TOTAL_DOCS + 1, BATCH_SIZE):
        end_id = min(start_id + BATCH_SIZE - 1, TOTAL_DOCS)
        tasks.append({"task_id": task_id, "start_id": start_id, "end_id": end_id})
        task_id += 1

    total_tasks = len(tasks)
    print(
        f"[MASTER] Iniciando lote de {TOTAL_DOCS} comprobantes en {total_tasks} tareas (batch={BATCH_SIZE})...",
        flush=True,
    )

    start_time = time.perf_counter()

    # 2. Publicar todas las tareas de forma asíncrona
    for t in tasks:
        channel.basic_publish(
            exchange="",
            routing_key=TASKS_QUEUE,
            body=json.dumps(t),
            properties=pika.BasicProperties(delivery_mode=2),
        )

    # 3. Reducción y consolidación idempotente
    completed_tasks = set()
    duplicates_ignored = 0
    worker_distribution = Counter()

    total_count = 0
    total_pen_cents = 0
    total_usd_cents = 0
    total_igv_cents = 0
    xor_checksum = 0

    def on_result(ch, method, properties, body):
        nonlocal duplicates_ignored, total_count, total_pen_cents, total_usd_cents, total_igv_cents, xor_checksum

        res = json.loads(body.decode("utf-8"))
        t_id = res["task_id"]

        if t_id in completed_tasks:
            duplicates_ignored += 1
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        completed_tasks.add(t_id)
        worker_distribution[res["worker_id"]] += 1

        total_count += res["count"]
        total_pen_cents += res["total_pen_cents"]
        total_usd_cents += res["total_usd_cents"]
        total_igv_cents += res["total_igv_cents"]
        xor_checksum ^= res["xor_checksum"]

        ch.basic_ack(delivery_tag=method.delivery_tag)

        if len(completed_tasks) % 20 == 0 or len(completed_tasks) == total_tasks:
            print(f"[MASTER] Progreso: {len(completed_tasks)}/{total_tasks} tareas consolidadas", flush=True)

        if len(completed_tasks) == total_tasks:
            ch.stop_consuming()

    channel.basic_consume(queue=RESULTS_QUEUE, on_message_callback=on_result, auto_ack=False)
    channel.start_consuming()

    elapsed = time.perf_counter() - start_time
    throughput = total_count / elapsed

    summary = {
        "mode": "distributed",
        "total_docs": total_count,
        "total_pen": total_pen_cents / 100.0,
        "total_usd": total_usd_cents / 100.0,
        "total_igv": total_igv_cents / 100.0,
        "xor_checksum": hex(xor_checksum),
        "elapsed_seconds": round(elapsed, 4),
        "throughput_docs_per_sec": round(throughput, 2),
        "duplicates_ignored": duplicates_ignored,
        "worker_distribution": dict(worker_distribution),
    }

    print("\n=== RESULTADO DISTRIBUIDO CONSOLIDADO ===", flush=True)
    print(json.dumps(summary, indent=2), flush=True)
    connection.close()


if __name__ == "__main__":
    main()