// Start one runsc invocation directly inside an existing cgroup v2 leaf.
#define _GNU_SOURCE

#include <errno.h>
#include <fcntl.h>
#include <linux/sched.h>
#include <signal.h>
#include <stdlib.h>
#include <stdio.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static long long monotonic_ns(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1000000000LL + t.tv_nsec;
}

int main(int argc, char **argv) {
    const char *timing_path = getenv("BENCH_CLONE_TIMING_PATH");
    long long started = timing_path ? monotonic_ns() : 0;
    int timing = -1;
    if (timing_path) {
        timing = open(timing_path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
        if (timing < 0 || unsetenv("BENCH_CLONE_TIMING_PATH") < 0) {
            perror("open launcher timings");
            return 1;
        }
    }
    if (argc < 3) {
        fprintf(stderr, "usage: %s cgroup command [args...]\n", argv[0]);
        return 2;
    }

    int cgroup = open(argv[1], O_PATH | O_DIRECTORY | O_CLOEXEC);
    if (cgroup < 0) {
        perror("open cgroup");
        return 1;
    }
    struct clone_args options = {
        .flags = CLONE_INTO_CGROUP,
        .exit_signal = SIGCHLD,
        .cgroup = cgroup,
    };
    long child = syscall(SYS_clone3, &options, sizeof(options));
    if (child < 0) {
        perror("clone3 CLONE_INTO_CGROUP");
        return 1;
    }
    if (child == 0) {
        if (timing >= 0 && dprintf(timing, "before_exec %lld\n", monotonic_ns()) < 0) {
            perror("record clone timings");
            _exit(1);
        }
        execvp(argv[2], &argv[2]);
        perror("execvp");
        _exit(127);
    }

    close(cgroup);
    int status;
    struct rusage usage;
    while (wait4(child, &status, 0, timing >= 0 ? &usage : NULL) < 0) {
        if (errno != EINTR) {
            perror("wait4");
            return 1;
        }
    }
    if (timing >= 0) {
        long long exited = monotonic_ns();
        struct timespec now;
        clock_gettime(CLOCK_REALTIME, &now);
        long long exited_unix_ns = now.tv_sec * 1000000000LL + now.tv_nsec;
        long long cpu_us = (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) * 1000000LL
                           + usage.ru_utime.tv_usec + usage.ru_stime.tv_usec;
        if (dprintf(timing, "entry %lld\nwait_done %lld\nwait_done_unix %lld\nrestore_cli_cpu_us %lld\n",
                    started, exited, exited_unix_ns, cpu_us) < 0) {
            perror("record process exit");
            return 1;
        }
        close(timing);
    }
    if (WIFEXITED(status)) {
        return WEXITSTATUS(status);
    }
    return 128 + WTERMSIG(status);
}
