# Ray 预热实例的可写工作目录

`RaySnapshotExecutor` 可以配置节点本地的 `workspace_root`。调用 `create.remote(request_number, cpu, memory, workspace="job-123")` 时，执行器在交付前把根目录下的 `job-123` 按读写方式挂到 guest 的 `/workspace`。根目录由执行器运营方配置，受信任的调度方为任务分配子目录。同一目录可以保留任务输出，隔离任务应使用各自的目录。

执行器逐级以目录 FD 打开相对路径，拒绝绝对路径、路径回退和符号链接。每次挂载使用独立的 LISAFS Gofer，它对该目录创建非递归挂载副本、进入独立根目录并安装 Gofer 的 seccomp 策略。挂载禁止解释设备节点和 setuid，保留正常的文件读、写和重命名。任务删除时销毁 Sentry、回收 Gofer 并检查 cgroup 清空，宿主工作目录及其输出由调用方管理。

运行时使用包含 `./runsc-probe-lease-workspace.patch` 的 runsc 构建。使用 `./bench_cce_ray_workspace.sh KUBECONFIG POD RELEASE_TAR_GZ IMAGE_CACHE` 在隔离 Ray 中验证。测试在池就绪后才创建两个宿主目录，并验证双向读写、宿主子挂载隔离、越界路径拒绝及租约回收。
