# Docker: A practical conceptual guide

## 1. Containers and the kernel
The kernel manages processes, memory, CPU and devices. A container is an isolated process or group of processes, not a separate virtual machine. Linux namespaces isolate what processes see; cgroups account for and limit resources.

On Linux, containers share the host Linux kernel. On macOS, Docker Desktop runs a Linux virtual machine, and Linux containers share that VM's kernel. Each container does not require its own VM.

## 2. Docker architecture
```text
Docker CLI -> Docker API -> Docker daemon
                               |
                        container runtime
                               |
                         Linux kernel
```
The CLI sends commands to the daemon, which manages images, containers, networks and volumes. Lower-level runtimes such as containerd and runc launch containers; the kernel enforces isolation.

## 3. Images and containers
An image is a reusable, layered template containing application files and dependencies. A container is an instance of an image with runtime configuration and a writable layer. Multiple containers can run independently from one image.

```dockerfile
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
CMD ["python", "app.py"]
```
FROM chooses a base image; WORKDIR sets the working directory; COPY copies build-context files; RUN executes during the build; CMD defines the default runtime command. ENTRYPOINT can define the executable that receives CMD arguments. JSON-array form runs the executable directly; shell form invokes a shell.

`docker build -t my-app .` builds an image. `docker run my-app` creates and starts a container. The container normally stops when its main process exits. `docker start` restarts an existing stopped container; `docker exec` runs an additional command inside a running container.

Changing local source does not change an existing image. Rebuild and recreate the container, or mount the source for development. Copying requirements before source code allows dependency layers to be cached.

## 4. Storage
The writable layer survives stopping and restarting the same container, but is lost when the container is removed. Named volumes survive container removal unless explicitly deleted. Bind mounts expose a host file or directory inside a container.

Kafka is stateful because its logs must persist. Mount a volume at the broker's configured data directory. Redis may also require persistence, depending on its role and configuration. Stateless services do not depend on local durable application state. Volumes are not backups and do not protect against physical host failure.

## 5. Networking
Each ordinary container has its own network namespace. localhost inside a container means that container, not the host or another container.

```text
Host application -- published port --> Kafka container
Python container -- kafka:9092 ------> Kafka container
Python container -- redis:6379 ------> Redis container
```
On a shared Compose network, service names resolve to containers. Port mapping such as `9092:9092` publishes a container port on the host; it is not needed merely for communication on the same container network.

On Docker Desktop, `host.docker.internal` normally reaches the host. On Linux it may need configuration. Containers can reach external APIs subject to DNS, firewall and proxy settings.

Kafka clients first contact a bootstrap server, then use the broker's advertised listeners. Those advertised addresses must be reachable from the client's network. Publishing a port alone does not fix an incorrect advertised listener.

## 6. Docker Compose
Compose defines services, images/builds, networks, volumes and environment variables in YAML. For a telemetry project, use separate producer, Kafka, consumer and Redis services.

`docker compose up -d` starts the stack; `docker compose logs -f` follows logs; `docker compose down` removes containers and default networks. `down -v` also removes declared named volumes except external volumes. Startup order does not guarantee readiness: use health checks and retries.

## 7. Registries and Codespaces
Registries store images, not running containers. Pull downloads an image; push uploads a tagged image. Tags can change; digests identify specific images.

In Codespaces, Docker can use a remote daemon, a mounted host socket or Docker-in-Docker. These are different architectures; inspect the environment rather than assuming which is used. Docker socket access is highly privileged.

## 8. Troubleshooting
- Container exits: inspect logs, exit status and startup command.
- Connection refused: check readiness, network, port and advertised listeners.
- Code changes missing: rebuild/recreate or check mounts.
- Data lost: check data directory, volume and removal commands.
- Slow system: inspect CPU, memory and disk.

The objective is to understand the boundaries between image, process, kernel, network and storage so you can validate and debug AI-generated implementations.
