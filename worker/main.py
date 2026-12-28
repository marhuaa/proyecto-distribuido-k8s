import json
import os
import socket
import time
import pika
from common.processor import generate_soap_xml, process_soap_xml

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq-service")
TASKS_QUEUE = os.getenv("TASKS_QUEUE", "tasks_queue")
RESULTS_QUEUE = os.getenv("RESULTS_QUEUE", "results_queue")
HASH_ITERATIONS = int(os.getenv("HASH_ITERATIONS", "200"))
WORKER_ID = socket.gethostname()


def connect_rabbitmq():
    while True:
        try:
            params = pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                heartbeat=30,
                blocked_connection_timeout=300,
            )
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            print(f"[{WORKER_ID}] Esperando a RabbitMQ en {RABBITMQ_HOST}...", flush=True)
            time.sleep(2)


def main():
    connection = connect_rabbitmq()
    channel = connection.channel()

    channel.queue_declare(queue=TASKS_QUEUE, durable=True)
    channel.queue_declare(queue=RESULTS_QUEUE, durable=True)

    # Balanceo justo: cada Worker toma solo 1 tarea a la vez
    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        task = json.loads(body.decode("utf-8"))
        task_id = task["task_id"]
        start_id = task["start_id"]
        end_id = task["end_id"]

        t0 = time.perf_counter()
        count = 0
        total_pen_cents = 0
        total_usd_cents = 0
        total_igv_cents = 0
        xor_checksum = 0

        for doc_id in range(start_id, end_id + 1):
            xml_data = generate_soap_xml(doc_id)
            res = process_soap_xml(xml_data, hash_iterations=HASH_ITERATIONS)

            count += 1
            total_igv_cents += res["igv_cents"]
            if res["currency"] == "PEN":
                total_pen_cents += res["total_cents"]
            else:
                total_usd_cents += res["total_cents"]
            xor_checksum ^= res["checksum"]

        result_payload = {
            "task_id": task_id,
            "worker_id": WORKER_ID,
            "count": count,
            "total_pen_cents": total_pen_cents,
            "total_usd_cents": total_usd_cents,
            "total_igv_cents": total_igv_cents,
            "xor_checksum": xor_checksum,
            "processing_time": round(time.perf_counter() - t0, 4),
        }

        ch.basic_publish(
            exchange="",
            routing_key=RESULTS_QUEUE,
            body=json.dumps(result_payload),
            properties=pika.BasicProperties(delivery_mode=2),
        )

        # ACK manual: si el Pod muere antes de esta línea, RabbitMQ reencola la tarea
        ch.basic_ack(delivery_tag=method.delivery_tag)
        print(
            f"[{WORKER_ID}] Tarea {task_id} ({start_id}-{end_id}) completada en {result_payload['processing_time']}s",
            flush=True,
        )

    channel.basic_consume(queue=TASKS_QUEUE, on_message_callback=callback, auto_ack=False)
    print(f"[{WORKER_ID}] Listo y esperando tareas en '{TASKS_QUEUE}'...", flush=True)
    channel.start_consuming()


if __name__ == "__main__":
    main()