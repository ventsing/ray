# Ray SandboxPool 部署与容量设计

`SandboxPool` 用一个长驻 Ray Actor 管理多个 rootless gVisor 沙箱。Ray 为执行器做一次资源调度，执行器根据 CPU 压力决定能否创建更多沙箱。每个沙箱保留自己的 cgroup CPU 和内存限额。

建议先交付 **rootless 执行器、两级预热、命令级准入和跨执行器改派**。用物理内存限制存活沙箱数量，用可调的执行并发吸收 CPU 突发。出现持续资源压力时，在命令或模型轮次边界转移会话。应用初始化或进程状态恢复仍达不到目标时，再试验快照。

当前分支已实现 **单池 CPU 创建超发、内存硬预算准入和沙箱硬限额**。预热、命令级准入、保障容量、跨池改派和会话迁移属于后续工作。

gVisor 的新建沙箱默认在 runsc 写出 Sentry PID 后返回。需要等待 `running` 再交付的部署可以设置 `RAY_SANDBOX_EARLY_READY=0`，并保持 `early_ready` 参数为默认值。性能测试将创建返回与首条 guest 命令成功分开计时。

## 请求如何进入执行器

1. **选执行器。** 路由器优先复用同一会话的沙箱。新会话从具备物理内存余量和执行槽位的执行器中选择目标，再考虑模板缓存命中和预计排队时间。资源状态用于选择目标，目标执行器负责原子预留和最终准入。
2. **准备沙箱。** 有匹配的干净热沙箱就领取。缺少热实例时，从本地已缓存的镜像创建，缓存未命中则限速拉取。已知会话将调用工具时，可以在模型推理期间提前准备。为预热设有效期和预算。
3. **执行命令。** 初始化和 `exec` 分别消耗各自的并发预算。保障类任务使用预留执行槽位和内存，可中断任务借用空闲槽位。排队计入请求截止时间。负载上升时先停止补池和超发，再按可用容量改派。
4. **保留或回收。** 同一会话可以在租约内复用实例。空闲内存不足时优先回收未领取的热实例，再在可暂停的边界迁移其他会话。整个资源池都满时，按优先级和截止时间排队或拒绝。

## 部署方式

```text
Ray 调用方 → 长驻 SandboxPool Actor → 多个 gVisor 沙箱

执行器容器的 cgroup             Kubernetes / 容器运行时管理外层限额
└── 委派给执行器的 cgroup v2 子树
    ├── executor               Ray worker 和沙箱启动器
    ├── sandbox-A              由执行器写入沙箱限额
    └── sandbox-B
```

- **Kubernetes 内混部。** 把执行器部署到独立 Pod，可以与推理 Pod 共享节点。Kubernetes 按执行器 Pod 的声明做调度，kubelet 和运行时管理外层容器限额。单个沙箱的创建与回收不产生 Kubernetes 对象。所有子沙箱和执行器自身的用量都计入外层限额。
- **集群外执行。** 如果集群无法提供 cgroup v2 委派，或混部影响推理 SLO，把执行器放到具备条件的独立节点或外部集群。通过独立服务接口提交任务和取结果。cgroup 和 gVisor 的要求由执行节点满足，调用方无需 cgroup 写权限。
- **容量和故障范围。** 每个执行器 cgroup 运行一个池，避免多个池分别为同一预算记账。一个执行器故障会影响它管理的所有沙箱。多个执行器各自维护预算，并通过调度或负载均衡分散请求。

## Kubernetes Kata 后端

在 Ray worker 可访问的 Kubernetes 集群启用名为 `kata` 的 RuntimeClass，并准备符合其调度约束的节点。Ray worker 的 `PATH` 需要有 `kubectl`。可通过 `KUBECONFIG` 或 worker Pod 的服务账号提供 Kubernetes 凭据。调用者在目标命名空间需要有 Pod 的 `create`、`get`、`list`、`watch` 和 `delete` 权限，以及 `pods/exec` 的 `get` 和 `create` 权限。

```python
from ray.experimental.sandbox import SandboxRuntime

runtime = SandboxRuntime(backend="kata", kubernetes_namespace="default")
sandbox_id = runtime.create(
    "ubuntu:24.04",
    cpu=1,
    memory="256Mi",
    network="public",
    timeout_seconds=90,
)
try:
    print(runtime.exec(sandbox_id, ["uname", "-r"]).stdout)
finally:
    runtime.delete(sandbox_id)
```

默认使用 `kata`。在节点已配置 Firecracker 且集群已注册 `kata-fc` 的环境中，设置 `kubernetes_runtime_class="kata-fc"` 即可让同一套接口创建 Firecracker Pod。此参数接受 `kata` 或以 `kata-` 开头的 RuntimeClass 名称，也适用于 `SandboxPool` 和 `ray.experimental.sandbox.create`。该设置选择现有 RuntimeClass，快照恢复仍需单独接入。

`SandboxPool` 和 `ray.experimental.sandbox.create` 同样接受 `backend="kata"` 和 `kubernetes_namespace`。池的 `create` 调用也需要传入 `network="public"`。Kata 使用普通 Pod 网络，访问范围由集群的 CNI 和 NetworkPolicy 管理。每个沙箱创建一个 Pod，等待 Pod Ready 后交还 ID。镜像需要提供 `/bin/sh`、`sleep` 和 `cat`，使用命令超时还需要支持 `-k` 的 `timeout`。文件读写作用于 Pod 内文件系统。

CPU 和内存请求等于限额。CPU 支持毫核精度，内存采用 CCE 的 256 MiB 至 64 GiB 范围。池按容器请求执行固定预算准入，Kubernetes 调度另外计入 RuntimeClass 的 Pod overhead。Kata 暂未接入宿主目录挂载、GPU 和 gVisor 快照。

### Kata 预热与测速

在 Kata `SandboxPool` 上调用 `prewarm(image, cpu=..., memory=..., network="public")` 创建一个 Ready Pod。后续 `create` 按镜像引用、CPU、内存、工作目录和网络匹配，并查询 Pod 的就绪状态。预热占用同一池的预算，领取后的 Pod 只服务一次租约。调用方负责按需求补充库存，可用 `drain_warm()` 清理空闲库存。

用 `python/ray/experimental/sandbox/probes/bench_kata.py` 对照新建 Pod 和预热领取，`--runtime-class kata-fc` 选择 Firecracker。首条 guest 命令从每次请求开始计时，另报空闲 Pod 的准备耗时。重复用同一镜像测量时，节点可能已经缓存镜像，报告应注明镜像缓存是否已预热。

## 平台前置条件

| 检查项 | 要求 |
| --- | --- |
| Ray 和工具 | 使用包含本分支 `SandboxPool` 的 Ray 构建。执行器的 `PATH` 包含适配架构和内核页大小的 `runsc`，以及 `mkfs.erofs` 1.7+。 |
| Rootless 权限 | 用实际运行 Ray 的用户验证 user namespace，再通过真实沙箱启动验证 gVisor 所需的 namespace 和系统调用权限。由平台为专用执行器配置相应的 seccomp 和 LSM 策略。 |
| cgroup v2 | 为执行器提供可写的委派子树，并启用 `cpu` 和 `memory` 控制器。委派根下的进程放在叶子 cgroup。执行器需要能创建子 cgroup、迁移启动进程，并写入子 cgroup 的 `cgroup.kill`。 |
| 路径 | `RAY_SANDBOX_CGROUP_PATH` 指向可写委派子树。池的 `cpu_pressure_path` 指向涵盖执行器和所有沙箱的外层 cgroup 的 `cpu.pressure`。把环境变量传到实际运行 Actor 的 worker。 |
| 镜像和磁盘 | 确认执行器能拉取目标架构的批准镜像，给镜像缓存和可写层留足磁盘空间。沙箱只接收任务所需的数据，避免挂载 Ray 工作区、凭据或推理设备。 |
| 首期范围 | 池创建 rootless CPU 沙箱，使用 `network="none"`。Ascend 推理继续由普通 Ray worker 执行。 |

在目标执行器环境内用实际运行用户做基础探测：

```bash
findmnt -t cgroup2
cat /sys/fs/cgroup/cgroup.controllers
unshare --user --map-root-user --mount -- true
command -v runsc mkfs.erofs
getconf PAGESIZE
```

这些检查之后，还需要用真实沙箱验证进程迁移、限额写入和回收。WSL 2 可以做单节点功能验证，建议用 systemd 管理委派。Kubernetes 混部性能和节点资源回收行为在目标节点上验收。

## 准入与容量

- **CPU 基础预算**由 `cpu_budget` 配置。已准入沙箱的 CPU 硬限额之和超过基础预算时，池会读取 CPU PSI 的 `some avg10`。指标低于阈值时，最大准入预算为基础预算乘以 `cpu_overcommit_ratio`。压力达到阈值或读不到指标时，按基础预算判定新请求。已创建沙箱继续运行。
- **内存预算**由 `memory_budget` 配置。已准入和正在创建的沙箱都按内存硬限额记账。给执行器自身、未计入沙箱 cgroup 的缓存及启动峰值保留物理内存余量。
- **硬限额**由子 cgroup 的 `cpu.max` 和 `memory.max` 执行。CPU 限额是带宽上限。加大超发倍率可以增加同时存活的沙箱数量，外层 cgroup 仍限制总 CPU 吞吐。
- **生命周期**由调用方负责。创建失败会释放预留。创建成功后，调用方应在任务结束或沙箱 OOM 后删除沙箱以释放预算。当前接口在容量不足时返回 `SandboxCreationError`，调用方自行决定是否排队或重试。

例如，执行器外层上限为 8 核和 16 GiB，给池分配 6 核、12 GiB，CPU 超发倍率设为 2。每个沙箱限额为 1 核、1 GiB 时，CPU 低压下最多准入 12 个，高压时按 6 核基础预算判定新请求。所有沙箱同时执行仍受外层 8 核约束。这个例子用于说明记账方式，实际预算由启动峰值、空闲占用和目标负载决定。

### 快速验证

先设置实际 worker 的 `RAY_SANDBOX_CGROUP_PATH`，再在调用方环境设置 `EXECUTOR_CPU_PRESSURE_PATH`，其值为 worker 内可读的外层 `cpu.pressure` 路径。使用具备委派权限的 Ray worker 运行：

```python
import os

import ray
from ray.experimental.sandbox import SandboxPool

ray.init()
pool = ray.remote(SandboxPool).options(num_cpus=1, max_concurrency=4).remote(
    cpu_budget=1,
    memory_budget="2Gi",
    cpu_pressure_path=os.environ["EXECUTOR_CPU_PRESSURE_PATH"],
    cpu_overcommit_ratio=2,
    cpu_pressure_threshold=10,
)
created = []
try:
    for _ in range(2):
        created.append(
            ray.get(pool.create.remote("python:3.12-slim", cpu=1, memory="512Mi"))
        )
    result = ray.get(pool.exec.remote(created[0], ["python", "--version"], timeout=10))
    print(result.stdout)
finally:
    for sandbox_id in created:
        ray.get(pool.delete.remote(sandbox_id))
```

CPU 压力低时，两个沙箱都能创建。生产部署要用节点组或 Ray 自定义资源把 Actor 定位到具备委派权限的执行节点。

## 内存与 swap

当前 Ray 对受限沙箱写入 `memory.swap.max=0` 和 `memory.oom.group=1`。单个沙箱触发自身 cgroup 的 OOM 时，以该沙箱为回收单位。执行器或节点触发 OOM 时，影响范围可能扩大。

| 场景 | 配置和影响 |
| --- | --- |
| 延迟敏感任务 | 保持零 swap。用物理内存预算准入，同时监控父级内存余量、压力和 OOM。 |
| 可中断沙箱试点 | 节点先提供 swap。Kubernetes 还需要支持的 kubelet 和运行时配置，检查 `failSwapOn`、`LimitedSwap` 以及执行器实际获得的非零配额。Ray 需要新增按沙箱设置 `memory.swap.max` 的能力，默认值保持 0。 |
| `vm.swappiness` | 影响内核回收时的换页倾向。该设置不会分配 swap，也不会放宽 cgroup 的 swap 限额。做试点时观察换入、磁盘 I/O 和尾延迟。 |

把 swap 作为可中断任务的短时缓冲，并用实测的物理内存做保障容量规划。灰度同时观察 `memory.swap.current`、`memory.pressure`、`memory.events` 和同节点推理 P99。

## SLO 与生产验收

当前池只控制**沙箱创建准入**。多个已启动的沙箱可以同时执行命令，CPU PSI 的 10 秒平均值也会滞后于突发。启用生产超发前，补齐以下控制：

1. **执行准入和公平性。** 分别限制存活沙箱数、并行启动数和正在执行的命令数。为保障类请求预留内存和执行槽位，确保队列有界，并把排队算入请求截止时间。
2. **压力反馈和回收。** 结合 CPU 限流、内存余量、PSI、OOM 与延迟收紧准入。先暂停低优先级任务，再回收空闲或明确可中断的沙箱。压力持续回落后逐步恢复容量。
3. **混部资源保护。** 节点层保护高优先级推理所需的 CPU 和内存。可以参考 Koordinator 管理执行器 Pod 的可回收资源，逐沙箱准入仍由执行器完成。
4. **故障与重试。** 验证创建失败、回收失败、Actor 或 Pod 异常退出时的剩余进程和 cgroup。调用方应按任务标识处理重试和重复提交，避免重复执行有副作用的命令。
5. **资源和隔离边界。** 设置镜像缓存和磁盘用量预算，验证大量进程、文件和输出时的行为。检查沙箱间的文件隔离、工作区和凭据不可见，以及首期离线模式的断网行为。

| 验收用例 | 验证点 |
| --- | --- |
| 低压、高压、指标缺失 | 验证低压增加存活数量，高压或指标缺失时新建准入回到基础预算。 |
| 创建突发、删除、失败 | 验证并行创建的预留、失败后释放、删除后的 cgroup 清理和预算复用。 |
| 单沙箱 OOM、父级内存压力 | 验证单沙箱达到限额时的终止行为，测出执行器与其他沙箱所需的余量。 |
| CPU 和内存混部阶梯压测 | 比较关闭与开启超发的吞吐、创建和执行 P99、排队、拒绝和中断率。同时检查推理 P99 和错误率。 |
| 同批沙箱恢复运行 | 模拟同一批 rollout 在模型返回后一起发起 `exec`。验证执行准入能吸收同步突发，高优先级请求仍有可用槽位。 |
| 指标和告警 | 上报池的已用预算、活跃沙箱数、并行命令数、CPU 限流、内存压力、OOM、回收时长，以及启用 swap 时的换入和磁盘延迟。 |

已在本地通过 60 项相关测试，并用本地 Ray Actor 和模拟后端验证了低压准入、高压拒绝及删除回收。当前容器缺少 `runsc` 和可写的 cgroup v2 委派，真实 gVisor、Kubernetes 混部和 swap 尚未验收。

## 冷启动策略调研

### 从 AWS Lambda 借鉴的两级预热和执行槽

SnapStart 之前，AWS Lambda 已复用同一函数的执行槽，并在 worker 上保留少量预启动的通用 Firecracker microVM 来加速新槽创建。2019 年推出的 Provisioned Concurrency 进一步为指定函数版本预先完成初始化。这三种路径分别减少环境创建、基础运行时启动和函数自身初始化的成本。[Firecracker 论文，§4.1](https://www.usenix.org/system/files/nsdi20-paper-agache.pdf) · [Provisioned Concurrency 发布说明](https://aws.amazon.com/blogs/aws/new-provisioned-concurrency-for-lambda-functions/)

在当前 Ray 路径中，第一级用节点本地 OCI 层和 EROFS 缓存预热基础镜像，第二级按高频模板维护少量已就绪的干净沙箱。每个热实例绑定镜像 digest 和运行配置，领取时分配给一个会话。未命中时走正常创建。对有严格启动 SLO 的模板，可以在物理内存预算内预留最低就绪数。补池目标可从新实例领取速率乘以补池耗时估算，再按突发和内存约束修正。

Lambda 将执行槽分为初始化、空闲和执行中，按整机用量的高分位风险做统计超售。同一应用的突发请求通常相关。Ray 可以沿用这三类状态计量资源：空闲实例主要记常驻内存，初始化和执行分别按各自的并发预算准入。用真实负载调整超发倍率，并把同批唤醒纳入验收。论文报告的历史超售比没有给出可直接套用到这套负载的预算参数。[Firecracker 论文，§4.2、§5.4](https://www.usenix.org/system/files/nsdi20-paper-agache.pdf)

### 业界方案与适用性

| 策略 | 公开实践 | 对当前 Ray 执行器的适用性 |
| --- | --- | --- |
| 镜像预取和缓存 | Fargate 的 SOCI 用镜像索引按需加载文件，提前启动应用。[Fargate SOCI](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/fargate-tasks-services.html) | **先做。** Ray 已有节点本地的镜像层和 EROFS 缓存。按镜像 digest 预取高频模板，分别测冷节点和 EROFS 命中。SOCI 作用于兼容的容器镜像加载路径，接入 Kubernetes 外层运行时不会自动改变 Ray 内层 EROFS 构建。[Ray 镜像缓存](image_manager.py) |
| 小型常驻热池 | Kubernetes Agent Sandbox 的 `SandboxWarmPool` 预建实例，缩短领取延迟。[KubeRay 与 Agent Sandbox](../../../../doc/source/kuberay/examples/rayjob-agent-sandbox.md) | **适合 rootless。** 在长驻 Actor 内按高频模板补充已通过 readiness 检查的干净沙箱。热池占用纳入同一内存预算，设置闲置回收和启动速率上限。跨租户分发时，一个实例只分配一次。 |
| 初始化模板快照 | E2B 在模板构建时运行启动命令，通过 ready 检查后保存含运行进程的快照。AWS Lambda SnapStart 从初始化后的 Firecracker 快照扩容。[E2B 模板](https://docs.e2b.dev/template/start-ready-command) · [Lambda SnapStart](https://docs.aws.amazon.com/lambda/latest/dg/snapstart.html) | **适合初始化很重且可复用的工作负载。** 对 Python 导入或服务启动做快照时，目标进程需要在 checkpoint 时仍存活。若每次 `exec` 都启动新的解释器，快照无法替该新进程跳过导入。 |
| gVisor 后台恢复 | `runsc restore` 可先恢复内核状态，再后台读取应用数据，优先读取应用正在访问的缺页。[gVisor checkpoint/restore](https://gvisor.dev/docs/user_guide/checkpoint_restore/) | **优先做独立 PoC。** 仓库已有对应路径。当前要求 `rootless=False` 和 `SYS_PTRACE`，后台恢复需要未压缩 checkpoint。Ray 检查 checkpoint 所在节点和 EROFS 镜像构建的一致性。当前 `SandboxPool` 只创建 rootless 沙箱，尚未接入快照恢复。[Ray 限制](../../../../doc/source/core/sandboxes.md#suspend-and-resume-for-multi-turn-rollouts) · [恢复实现](backend/gvisor.py) |
| CRIU 工作负载进程树恢复 | CRIU 提供 `lazy-pages`、`userfaultfd` 和可选的远端 page server。[CRIU lazy restore](https://criu.org/CLI/cmd/lazy-pages) · [CRIU 手册](https://github.com/checkpoint-restore/criu/blob/criu-dev/Documentation/criu.txt) | **适合独立试验。** 以 Linux 进程或兼容的 OCI 运行时为 checkpoint 对象。CRIU 与 `runsc` 管理的 guest 状态路径不同。更换执行后端时，需要重新验证隔离边界以及恢复所需的权限和资源兼容性。 |
| Firecracker microVM 快照 | Firecracker 支持文件后端按页加载，也支持由专门的 userspace handler 通过 `userfaultfd` 供页。[Firecracker 快照页恢复](https://github.com/firecracker-microvm/firecracker/blob/main/docs/snapshotting/handling-page-faults-on-snapshot-resume.md) | **备选后端。** 适合有 KVM 的独立节点。当前容器未暴露 `/dev/kvm`。采用 microVM 时要重新测内存密度、快照 I/O 和首条命令延迟。 |

### CRIU 缺页恢复与工作集

1. **保存状态。** 先把工作负载初始化到可安全恢复的点，保存进程树和内存镜像，并保证可写文件系统与 checkpoint 一致。CRIU 的 pre-dump 和 dirty-page tracking 缩短的是最终冻结和保存时间。创建新实例仍取决于恢复路径。[CRIU 内存变更跟踪](https://github.com/checkpoint-restore/criu/blob/criu-dev/Documentation/under-the-hood/memory-changes-tracking.md)
2. **先恢复可运行状态，再按需补页。** 对可延迟恢复的映射，CRIU 用 `userfaultfd` 接收缺页事件。首次访问缺失页时，执行线程等待，`lazy-pages` 从本地快照或远端 page server 取页，再用 `UFFDIO_COPY` 填入进程地址空间。PoC 优先使用节点本地 NVMe。逐页远程取数会把网络和存储尾延迟带入命令路径，还增加了 page server 故障时的恢复风险。[Linux userfaultfd](https://docs.kernel.org/admin-guide/mm/userfaultfd.html) · [CRIU 供页实现](https://github.com/checkpoint-restore/criu/blob/criu-dev/criu/uffd.c)
3. **按首条命令的工作集预取。** 若同模板不同请求反复访问相同的快照页，可记录这些页并批量预取，剩余页继续按需加载。REAP 验证了这种思路。FaaSnap 同时指出，输入变化造成工作集漂移时，预取收益会下降，未命中的页仍会阻塞。预取要有字节和并发预算，并用不同输入验证首条命令 P99。[REAP](https://arxiv.org/abs/2101.09355) · [FaaSnap](https://www.sysnet.ucsd.edu/~voelker/pubs/faasnap-eurosys22.pdf)
4. **实测兼容性和权限。** 用目标内核、架构、CRIU 与 OCI 运行时版本验证 `userfaultfd`、所需权限和映射支持。按实际任务验证挂载、共享内存、外部文件描述符和网络重连。快照保存在受控目录里，避免从共享模板继承租户数据、凭据、随机状态或唯一标识。[CRIU 手册](https://github.com/checkpoint-restore/criu/blob/criu-dev/Documentation/criu.txt) · [SnapStart 唯一性](https://docs.aws.amazon.com/lambda/latest/dg/snapstart.html#snapstart-compatibility)

### Catalyzer 如何借鉴

Catalyzer（ASPLOS 2020）将应用初始化移到离线阶段。恢复时只在关键路径重建必要的系统状态，通过文件映射和写时复制按需加载内存，并推迟可延后的 I/O 重连。负载很热时，论文的 `sfork` 从未接收用户请求的已初始化模板沙箱派生新实例，复用应用与 guest 内核状态。论文在特定测试中报告 C hello-world 启动低于 1 ms，Java SPECjbb 启动低于 2 ms。这些数据的计时范围和环境与 Ray 的请求到命令返回不同。[Catalyzer 论文，§3–6](https://ipads.sjtu.edu.cn/zh/publications/DuASPLOS20.pdf)

可先借鉴三点：明确模板的初始化完成点，模板只含请求无关的状态，以及把首条命令无需的数据和连接移出关键路径。`sfork` 本身涉及对 gVisor、Go runtime 和内核的修改。当前优先通过干净热池和已有的 gVisor 后台恢复验证收益，只有这两条路径仍无法满足启动目标时，再评估运行时级派生。

### 快照对照试验

1. **现有 rootless 基线。** 用相同镜像和命令测试冷镜像、缓存命中、干净热池三条路径。分别记录申请到可执行、首条命令返回、后续命令的 P50/P95/P99，以及空闲实例内存和峰值吞吐。把热池和补池纳入执行器预算。
2. **专用节点上的 gVisor 快照。** 比较冷启动、完整恢复和未压缩快照的后台恢复。区分冷盘和页缓存命中、单实例和并行恢复。记录快照大小、后台恢复完成时间、首条命令、读字节数、I/O 压力与同节点推理 P99。后台恢复开始执行后仍可能持有快照文件，回收前确认加载完成。
3. **CRIU 研究对照。** 在独立执行器用同一类应用比较完整恢复、本地 lazy-pages、lazy-pages 加工作集预取。覆盖小工作集、大工作集和输入变化，记录阻塞缺页时间及预取命中率。仅在跨节点迁移成为需求时增加远端 page server 试验。

模板快照用于从干净状态创建多个新沙箱。多轮任务的挂起恢复保存的是该会话自己的状态，按租户和会话隔离存储。两者分别测冷启动和恢复延迟，保留独立的失败处理。

### 快照之外的启动优化

- **在模型推理期间提前准备。** 已知会话需要执行工具且模板已确定时，在上游推理期间异步申请沙箱。给预热请求设置预算和有效期，统计命中率、取消率和闲置内存。用同一批请求比较从工具调用到首条命令返回的 P99。该做法利用已知的上游阶段隐藏准备时间。[ORION 的依赖感知预热](https://www.usenix.org/conference/osdi22/presentation/mahgoub)
- **同一会话复用，加速重复命令。** 在同一信任边界内保持沙箱到会话结束或空闲超时。若首条命令主要耗在 Python 导入，可以在沙箱内预启专用工作进程，后续通过受控接口调用。固定依赖可提前放进镜像。先分段测沙箱创建、解释器启动和依赖导入，再选择优化点。[SOCK 对 Python 初始化的分析](https://www.usenix.org/conference/atc18/presentation/oakes)
- **固定能力工具可以试用 WebAssembly。** 对能编译成 Wasm、依赖少量宿主接口的工具，可试 Wasmtime 的预编译和池化实例化。通用 Shell、任意 OCI 镜像和原生扩展仍走 gVisor。按工具定义允许的宿主接口，并单独验收隔离和执行超时。[Wasmtime 快速实例化](https://docs.wasmtime.dev/examples-fast-instantiation.html)

### 超发后资源不足时的迁移

当前 `SandboxPool` 在本地拒绝超过预算的新建请求。跨执行器改派、会话状态迁移和自动回收需要由调度层实现。先按任务状态选择处理方式：

| 任务状态 | 处理方式 |
| --- | --- |
| 新请求或尚未执行的请求 | 从有物理内存余量、执行槽位且缓存了目标模板的执行器中选择目标。由目标执行原子准入和预留。资源不足的源执行器停止补池，优先释放未领取的热实例。 |
| 已有状态、处于命令或模型轮次边界 | 保存该会话明确声明的工作目录、产物和执行进度。在目标预留容量并启动干净的 rootless 沙箱，恢复必要状态后切换路由，再回收源沙箱。这条路径适合先做，进程内存、打开的连接和后台进程需要应用自行重建。 |
| 命令仍在执行，或必须保留进程内存 | 优先等到可暂停的应用边界。需要恢复完整进程状态时，单独评估支持跨节点恢复的运行时配置。当前 Ray 的 gVisor checkpoint 是节点本地的，`sandbox.restore()` 绑定来源节点，rootless 池也没有快照接口。[Ray 恢复限制](../../../../doc/source/core/sandboxes.md#suspend-and-resume-for-multi-turn-rollouts) |

实施顺序是先预留目标预算，再冻结源端新命令和提交会话状态，随后在目标恢复并检查就绪，最后切换路由和释放源端。给会话绑定可校验的租约代次，切换后旧执行器不能再接收命令或提交结果。有外部副作用的命令只有在具备幂等或去重机制时才自动重试。目标恢复失败时，按源端是否仍可用决定回退或从最近持久化状态重建。

瞬时 CPU 压力先用执行限流和停止超发消化。持续过载、内存余量不足或节点即将下线时，才按优先级迁移或中断。迁移会短暂占用两端容量，还会增加状态传输和恢复 I/O，需要预留迁移容量并限制并行数。整个资源池都已满时，按截止时间排队、拒绝或中断明确可回收的工作。验收时覆盖目标无容量、迁移失败、源端提前退出和在途请求重试，测好切换时长、丢失或重复执行率，以及推理与沙箱 P99。

AWS 从旧隔离栈过渡到 Firecracker 时，借执行槽自然回收逐步切流。Ray 可沿用这一做法完成节点排空：先停止源执行器接收新会话，再让可完成的会话自然退出，最后只迁移需要继续运行的会话。[Firecracker 论文，§4.3](https://www.usenix.org/system/files/nsdi20-paper-agache.pdf)

## 实施顺序与交付判据

| 阶段 | 交付内容与通过条件 |
| --- | --- |
| 1. 执行器基线 | 在目标节点跑通真实 rootless gVisor，验证 cgroup 限额、单沙箱 OOM 和删除清理。记录冷镜像、缓存命中及重复命令的延迟和内存占用。 |
| 2. 预热与 CPU 超售 | 加入按模板的干净热池和推理期间预热，同时交付有界队列、初始化和命令并发控制。选择能改善首条命令 P99、且满足推理 P99 和错误率目标的配置。 |
| 3. 多执行器与迁移 | 交付新请求改派、节点排空和轮次边界状态恢复。验证目标无容量、恢复失败和源端故障时的回退、状态持久化和重复执行防护。 |
| 4. 验证快照和额外内存机制 | 应用初始化或完整进程恢复确实构成瓶颈时，先做 gVisor 后台恢复 PoC，再按需要比较 CRIU lazy pages 或 Firecracker。Swap 单独在可中断池灰度，记录换入、I/O 尾延迟和推理 P99。 |

## 参考资料

- [Ray 沙箱部署和资源限额](../../../../doc/source/core/sandboxes.md#enforce-resource-limits)
- [SandboxPool 实现](pool.py) · [准入测试](tests/test_sandbox_pool.py)
- [Linux cgroup v2 委派](https://docs.kernel.org/admin-guide/cgroup-v2.html#delegation)
- [Kubernetes swap 管理](https://kubernetes.io/docs/concepts/cluster-administration/swap-memory-management/)
- [Koordinator 项目](https://github.com/koordinator-sh/koordinator)
- [WSL 的 systemd 支持](https://learn.microsoft.com/en-us/windows/wsl/systemd)
