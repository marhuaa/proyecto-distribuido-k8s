# Procesamiento Paralelo de Comprobantes XML/SOAP (Master–Worker en Docker y Kubernetes)

Aplicación distribuida contenerizada con **Docker** y orquestada en **Kubernetes (Kind)** bajo el patrón paralelo **Master–Worker**, diseñada para procesar en paralelo lotes deterministas de hasta **50,000 comprobantes XML/SOAP** con parseo estructural, cálculo exacto de IGV (18 %) y validación criptográfica SHA-256 iterativa.

La comunicación asíncrona se gestiona con **RabbitMQ** (`pika==1.3.2`) mediante colas durables, `prefetch_count=1`, confirmación manual (`basic_ack`) y reducción idempotente en el nodo Master con aritmética entera y *checksum* XOR de 64 bits.

> **Autor:** Joshua Gabriel Saraza Mamani  
> **Institución:** Universidad Nacional del Altiplano (UNAP) – Puno, Perú · Escuela Profesional de Ingeniería de Sistemas  
> **Fecha:** 28 de diciembre de 2026

---

## Tabla de contenidos

- [Arquitectura](#arquitectura)
- [Estructura del repositorio](#estructura-del-repositorio)
- [Requisitos y entorno de pruebas](#requisitos-y-entorno-de-pruebas)
- [Configuración (`ConfigMap`)](#configuración-configmap)
- [Guía de ejecución paso a paso](#guía-de-ejecución-paso-a-paso)
- [Pruebas de escalado y tolerancia a fallos](#pruebas-de-escalado-y-tolerancia-a-fallos)
- [Resultados experimentales](#resultados-experimentales)
- [Generación de gráficas](#generación-de-gráficas)
- [Sustentación en vivo (guia rápida)](#sustentación-en-vivo-guía-rápida)
- [Limitaciones conocidas y trabajo futuro](#limitaciones-conocidas-y-trabajo-futuro)

---

## Arquitectura

El clúster local (`proyecto-distribuido`) se compone de tres servicios principales desplegados en Kubernetes y desacoplados mediante descubrimiento DNS interno (`rabbitmq-service`):

- **Master (`Job: master-job`)**: particiona el lote en bloques (*chunks*), publica las tareas de forma asíncrona en `tasks_queue`, consume los resultados parciales desde `results_queue`, descarta duplicados mediante un conjunto en memoria (`completed_tasks`) y ejecuta la reducción final.
- **Broker (`Deployment` + `Service: rabbitmq-service`)**: gestiona las colas durables `tasks_queue` y `results_queue` con mensajes persistentes (`delivery_mode=2`) y sondas `tcpSocket` en el puerto `5672`. Expone el panel web de administración en el puerto `15672`.
- **Workers (`Deployment: worker-deployment`)**: réplicas escalables horizontalmente ($P = 1, 2, 4$) que consumen una tarea a la vez (`prefetch_count=1`), generan y procesan cada comprobante XML/SOAP del bloque y envían `basic_ack` solo después de publicar el resultado parcial.

### Mecanismos de sincronización y tolerancia a fallos

- **Aritmética exacta e independencia del orden**: los montos se acumulan en **centavos enteros** (`int`) y el *checksum* global se calcula con reducción XOR de 64 bits (operaciones conmutativas y asociativas). La consolidación ocurre en un único hilo consumidor en el Master.
- **Balanceo dinámico justo**: `channel.basic_qos(prefetch_count=1)` evita que un solo Worker acapare tareas en cola.
- **Confirmación manual y reencolamiento**: con `auto_ack=False`, si un Pod Worker muere antes de enviar `basic_ack`, RabbitMQ detecta el cierre de la conexión TCP y reencola la tarea automáticamente.
- **Idempotencia (*at-least-once*)**: si un Worker cae justo entre `basic_publish` del resultado y `basic_ack` de la tarea, el Master identifica el `task_id` repetido en `completed_tasks`, lo descarta e incrementa `duplicates_ignored`.
- **Autorrecuperación en Kubernetes**: el `ReplicaSet` de `worker-deployment` crea un Pod de reemplazo utilizando la imagen local (`imagePullPolicy: Never`).

---

## Estructura del repositorio

```text
proyecto-distribuido-k8s/
├── common/
│   └── processor.py               # Generador determinista y procesador XML/SOAP + SHA-256
├── sequential/
│   └── run_sequential.py          # Versión secuencial de referencia (baseline)
├── master/
│   ├── main.py                    # Publicación por bloques, consolidación idempotente y métricas
│   ├── requirements.txt           # pika==1.3.2
│   └── Dockerfile                 # Imagen optimizada basada en python:3.11-slim
├── worker/
│   ├── main.py                    # Consumidor con prefetch=1 y ACK manual
│   ├── requirements.txt           # pika==1.3.2
│   └── Dockerfile                 # Imagen optimizada basada en python:3.11-slim
├── k8s/
│   ├── configmap.yaml             # Variables de entorno desacopladas (app-config)
│   ├── rabbitmq.yaml              # ConfigMap, Deployment y Service de RabbitMQ
│   ├── worker-deployment.yaml     # Deployment escalable (P = 1, 2, 4) con resources
│   └── master-job.yaml            # Job del nodo Master
├── benchmarks/
│   ├── plot_metrics.py            # Script matplotlib para generar las gráficas
│   ├── metricas_rendimiento.png   # Gráfica Tp, Speedup, Eficiencia y Throughput
│   └── balanceo_y_fallos.png      # Distribución de tareas normal vs caída en caliente
├── informe_tecnico.tex            # Código fuente LaTeX del informe (máx. 5 páginas)
├── informe_tecnico.pdf            # Informe técnico compilado
├── .gitignore
└── README.md
```

---

## Requisitos y entorno de pruebas

- **Docker Desktop** con backend **WSL 2**
- **kubectl** y **Kind** (`Kubernetes in Docker`)
- **Python 3.11+** (para la ejecución secuencial local y `matplotlib` para gráficas)
- **LaTeX (`pdflatex`)** *(opcional, solo para recompilar `informe_tecnico.tex`)*

**Hardware y software usados en las mediciones:** ASUS TUF 15, Intel Core i5-11400H, 16 GB DDR4, Windows 11 con WSL 2, Docker Desktop, imágenes `python:3.11-slim` y `rabbitmq:3-management-alpine`.

| Componente (Kubernetes) | Imagen | CPU (`requests` / `limits`) | RAM (`requests` / `limits`) |
| :--- | :--- | :---: | :---: |
| RabbitMQ (`Deployment`) | `rabbitmq:3-management-alpine` | `200m` / `1000m` | `256Mi` / `512Mi` |
| Worker (`Deployment`) | `proyecto-worker:1.0` | `250m` / `1000m` | `128Mi` / `256Mi` |
| Master (`Job`) | `proyecto-master:1.0` | `100m` / `500m` | `128Mi` / `256Mi` |

---

## Configuración (`ConfigMap`)

Todos los parámetros del sistema se externalizan en `k8s/configmap.yaml` (sin IPs ni constantes fijas en el código):

| Variable | Valor final | Descripción |
| :--- | :--- | :--- |
| `RABBITMQ_HOST` | `rabbitmq-service` | Nombre DNS interno del `Service` de RabbitMQ |
| `TASKS_QUEUE` | `tasks_queue` | Cola durable de tareas pendientes |
| `RESULTS_QUEUE` | `results_queue` | Cola durable de resultados parciales |
| `TOTAL_DOCS` | `50000` | Cantidad total de comprobantes XML/SOAP |
| `BATCH_SIZE` | `250` | Comprobantes por bloque (`200` tareas en total) |
| `HASH_ITERATIONS` | `1000` | Iteraciones SHA-256 por comprobante (carga CPU) |

> Si modificas `k8s/configmap.yaml`, aplica los cambios y reinicia los Workers para que carguen el nuevo entorno:
> ```powershell
> kubectl apply -f k8s/configmap.yaml
> kubectl rollout restart deployment/worker-deployment
> kubectl rollout status deployment/worker-deployment
> ```

---

## Guía de ejecución paso a paso

Los comandos están pensados para **PowerShell** en Windows con Docker Desktop en estado `Engine running`.

### 1. Clonar el repositorio

```powershell
git clone [https://github.com/marhuaa/proyecto-distribuido-k8s.git](https://github.com/marhuaa/proyecto-distribuido-k8s.git)
cd proyecto-distribuido-k8s
```

### 2. Crear el clúster local con Kind

```powershell
kind create cluster --name proyecto-distribuido
kubectl get nodes
```

### 3. Construir las imágenes Docker y cargarlas en Kind

```powershell
docker build -t proyecto-master:1.0 -f master/Dockerfile .
docker build -t proyecto-worker:1.0 -f worker/Dockerfile .

kind load docker-image proyecto-master:1.0 --name proyecto-distribuido
kind load docker-image proyecto-worker:1.0 --name proyecto-distribuido
```

### 4. Ejecutar la versión secuencial de referencia (mismo entorno Linux)

```powershell
docker run --rm --cpus="1.0" `
  -e TOTAL_DOCS=50000 `
  -e HASH_ITERATIONS=1000 `
  -v "${PWD}/sequential:/app/sequential" `
  proyecto-worker:1.0 python sequential/run_sequential.py
```

### 5. Desplegar el clúster en Kubernetes

```powershell
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/rabbitmq.yaml
kubectl apply -f k8s/worker-deployment.yaml

kubectl rollout status deployment/rabbitmq-deployment
kubectl rollout status deployment/worker-deployment

kubectl apply -f k8s/master-job.yaml
kubectl logs -f job/master-job
```

*(Para un despliegue completo en un solo paso también puede ejecutarse `kubectl apply -f k8s/`, ya que tanto el Master como los Workers reintentan la conexión mientras RabbitMQ termina de arrancar.)*

### 6. Panel web de RabbitMQ *(opcional)*

```powershell
kubectl port-forward service/rabbitmq-service 15672:15672
```

Accede a `http://localhost:15672` con usuario y contraseña `guest`.

---

## Pruebas de escalado y tolerancia a fallos

### Escalado horizontal ($P = 1, 2, 4$)

Cambia el valor de `--replicas` a `1`, `2` o `4` y relanza el `master-job`:

```powershell
kubectl scale deployment worker-deployment --replicas=4
kubectl rollout status deployment/worker-deployment
kubectl delete job master-job --ignore-not-found
kubectl apply -f k8s/master-job.yaml
kubectl logs -f job/master-job
```

### Prueba de caída de un Pod Worker en caliente

Con `4` réplicas activas, se recomienda `--grace-period=1` (en lugar de `--grace-period=0 --force`) para que el kubelet envíe `SIGTERM` y luego `SIGKILL` confirmando la detención real del contenedor:

```powershell
$pod = kubectl get pods -l app=worker -o jsonpath="{.items[0].metadata.name}"
Write-Host "Pod objetivo: $pod"
kubectl delete job master-job --ignore-not-found
kubectl apply -f k8s/master-job.yaml
Start-Sleep -Seconds 2
kubectl delete pod $pod --grace-period=1
kubectl get pods -l app=worker
kubectl logs -f job/master-job
```

---

## Resultados experimentales

### Pruebas formales (`50,000` comprobantes, `BATCH_SIZE=250`, `HASH_ITERATIONS=1000`)

El *speedup* estándar se calcula como $S_p = T_1 / T_p$ ($T_1 = 23.7029\text{ s}$) y la eficiencia como $E_p = (S_p / P) \times 100\%$.

| Escenario | $T_p$ (s) | $S_p$ vs $T_1$ | $S_p$ vs $T_{\text{seq}}$ | $E_p$ (%) | Throughput (docs/s) | Reparto de 200 tareas |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| Secuencial (Docker, 1 CPU) | 23.9654 | — | 1.00× | — | 2,086.34 | 1 proceso local |
| Distribuido ($P = 1$) | 23.7029 | 1.00× | 1.01× | 100.0 % | 2,109.45 | `200` |
| Distribuido ($P = 2$, balanceada) | 15.5716 | 1.52× | 1.54× | 76.1 % | 3,210.97 | `100 / 100` |
| Distribuido ($P = 2$, anómala)* | 25.5536 | 0.93× | 0.94× | 46.4 % | 1,956.67 | `18 / 182` |
| Distribuido ($P = 4$, corrida 1) | 8.3275 | 2.85× | 2.88× | 71.2 % | 6,004.20 | `50 / 51 / 49 / 50` |
| Distribuido ($P = 4$, corrida 2) | 8.4599 | 2.80× | 2.83× | 70.0 % | 5,910.20 | `49 / 51 / 51 / 49` |
| **Distribuido ($P = 4$, promedio)** | **8.3937** | **2.82×** | **2.86×** | **70.6 %** | **5,956.85** | ~49–51 por Pod |
| $P = 4$ caída (`--grace-period=1`) | 8.5843 | 2.76× | 2.79× | 69.0 % | 5,824.61 | `15` (caído) / `38` (nuevo) / `48 / 49 / 50` |
| $P = 4$ caída (`--grace-period=0 --force`) | 8.6286 | 2.75× | 2.78× | 68.7 % | 5,794.71 | `49 / 50 / 48 / 49 / 4` |

*\*Corrida atípica excluida del promedio de escalado; refleja un caso de desbalanceo severo (*straggler*) probablemente causado por contención transitoria de CPU en WSL 2 o desconexión temprana de uno de los Workers.*

**Verificación de correctitud (idéntica en todas las ejecuciones formales):**

- `total_docs`: `50000`
- `total_pen`: `98972744.06`
- `total_usd`: `49547931.20`
- `total_igv`: `22655488.94`
- `duplicates_ignored`: `0`
- `xor_checksum`: `0x8a686e91b1880590`

**Observaciones principales:**

- **Ley de Amdahl**: con $S_4 = 2.82\times$, la fracción serial efectiva se estima en **~13.9 %** (atribuible a mensajería JSON en RabbitMQ, reducción centralizada en el Master y contención de CPU compartida en WSL 2).
- **Costo de recuperación**: la eliminación controlada de un Worker (`--grace-period=1`) solo agregó **+0.19 s (+2.27 %)** respecto al promedio de $P = 4$.

### Calibración preliminar (`20,000` comprobantes, `BATCH_SIZE=200`, `HASH_ITERATIONS=200`)

| Configuración | $T_p$ (s) | Throughput (docs/s) | Checksum |
| :--- | :---: | :---: | :--- |
| Secuencial (Windows host) | 13.6135 | 1,469.13 | `0x2c8c0cd1a5cada93` |
| Distribuido Docker ($P = 1$) | 2.2344 | 8,951.12 | `0x2c8c0cd1a5cada93` |
| Distribuido Docker ($P = 2$) | 1.3206 | 15,144.92 | `0x2c8c0cd1a5cada93` (`51 / 49`) |

Esta serie preliminar motivó aumentar la carga y mover la referencia secuencial al mismo contenedor Linux para evitar sesgos entre entornos.

---

## Generación de gráficas

Instala `matplotlib` si no lo tienes y ejecuta el script de métricas:

```powershell
pip install matplotlib
python benchmarks/plot_metrics.py
```

Se generan en `benchmarks/`:

- `metricas_rendimiento.png` ($T_p$, *Speedup*, Eficiencia y *Throughput*)
- `balanceo_y_fallos.png` (distribución de las 200 tareas en $P = 4$ normal vs caída controlada)

---

## Sustentación en vivo (guía rápida)

1. **Despliegue limpio:** `kubectl delete -f k8s/` (opcional antes de empezar), luego `kubectl apply -f k8s/` y verificar `kubectl get pods`.
2. **Corrida $P = 1$:** seguir `kubectl logs -f job/master-job` (~24 s) y mostrar el `xor_checksum`.
3. **Escalado a $P = 4$:** `kubectl scale deployment worker-deployment --replicas=4`, relanzar `master-job.yaml` (~8.4 s) y mostrar el reparto ~49–51 por Pod.
4. **Caída en caliente:** ejecutar el bloque con `--grace-period=1`, verificar el nuevo Pod en `Running` y confirmar que el `xor_checksum` no cambia y `duplicates_ignored` sigue en `0`.
5. **Métricas:** mostrar `benchmarks/metricas_rendimiento.png`, `benchmarks/balanceo_y_fallos.png` y conclusiones.

---

## Limitaciones conocidas y trabajo futuro

- El clúster corre en un solo nodo virtual (Kind sobre WSL 2), por lo que los Workers comparten CPU física y red virtual.
- El Master (`backoffLimit: 0`) y RabbitMQ (`replicas: 1`) no cuentan con alta disponibilidad ni persistencia externa del estado `completed_tasks`.
- **Mejoras previstas:** despliegue multinodo real, manejador explícito de `SIGTERM` y sondas *liveness* en los Workers, autoescalado horizontal (HPA) basado en profundidad de `tasks_queue`, y *quorum queues* en RabbitMQ.

---

## Limpieza del entorno

```powershell
kubectl delete -f k8s/
kind delete cluster --name proyecto-distribuido
```

