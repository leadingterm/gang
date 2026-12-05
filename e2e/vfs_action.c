#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

static void fail(const char *operation) {
    int error = errno;
    fprintf(stderr, "%s: errno %d (%s)\n", operation, error, strerror(error));
    exit(1);
}

static void expect(int condition, const char *message) {
    if (!condition) {
        fprintf(stderr, "assertion failed: %s\n", message);
        exit(1);
    }
}

static void close_fd(int fd) {
    if (close(fd) < 0) fail("close");
}

static void check_fds(void) {
    DIR *dir = opendir("/proc/self/fd");
    if (!dir) fail("opendir /proc/self/fd");
    int iterator = dirfd(dir);
    errno = 0;
    struct dirent *entry;
    while ((entry = readdir(dir)) != NULL) {
        char *end;
        long fd = strtol(entry->d_name, &end, 10);
        if (*entry->d_name && !*end && fd > 2 && fd != iterator) {
            fprintf(stderr, "unexpected inherited fd %ld in /proc/self/fd\n", fd);
            exit(1);
        }
        errno = 0;
    }
    if (errno) fail("readdir /proc/self/fd");
    if (closedir(dir) < 0) fail("closedir /proc/self/fd");
}

static void inaccessible(const char *path) {
    int fd = open(path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd >= 0) {
        fprintf(stderr, "open(%s, O_DIRECTORY) succeeded; expected inaccessible\n", path);
        close_fd(fd);
        exit(1);
    }
    struct stat st;
    if (stat(path, &st) == 0) {
        fprintf(stderr, "stat(%s) succeeded; expected inaccessible\n", path);
        exit(1);
    }
}

/* mountinfo escapes spaces, tabs, newlines and backslashes as octal bytes. */
static void unescape(char *line) {
    char *out = line;
    for (char *in = line; *in; in++) {
        if (in[0] == '\\' && in[1] >= '0' && in[1] <= '7' &&
            in[2] >= '0' && in[2] <= '7' && in[3] >= '0' && in[3] <= '7') {
            *out++ = (char)((in[1] - '0') * 64 + (in[2] - '0') * 8 + in[3] - '0');
            in += 3;
        } else {
            *out++ = *in;
        }
    }
    *out = '\0';
}

static void check_mounts(const char *cache) {
    FILE *file = fopen("/proc/self/mountinfo", "r");
    if (!file) fail("fopen /proc/self/mountinfo");
    char *line = NULL;
    size_t capacity = 0;
    while (getline(&line, &capacity, file) >= 0) {
        unescape(line);
        char *separator = strstr(line, " - ");
        expect(separator != NULL, "mountinfo entry has a filesystem separator");
        if (strstr(line, "vfs-lower") || strstr(line, "vfs-upper") ||
            strstr(line, "vfs-work") || strstr(line, cache) ||
            strncmp(separator + 3, "fuse ", 5) == 0 ||
            strncmp(separator + 3, "fuse.", 5) == 0) {
            fprintf(stderr, "unexpected host path or FUSE mount in mountinfo: %s", line);
            exit(1);
        }
    }
    if (ferror(file)) fail("getline /proc/self/mountinfo");
    free(line);
    if (fclose(file) != 0) fail("fclose /proc/self/mountinfo");
}

static void check_attempt_siblings(const char *host_work) {
    char *cwd = getcwd(NULL, 0);
    if (!cwd) fail("getcwd");
    char *work = strrchr(cwd, '/');
    expect(work && strcmp(work, "/work") == 0, "action starts in its merged work root");
    *work = '\0';
    char *attempt = strrchr(cwd, '/');
    expect(attempt && (size_t)(attempt - cwd) == strlen(host_work) &&
           strncmp(cwd, host_work, strlen(host_work)) == 0, "trusted work ancestor matches cwd");
    DIR *dir = opendir(host_work);
    if (!dir) fail("open work ancestor");
    int own = 0;
    errno = 0;
    struct dirent *entry;
    while ((entry = readdir(dir)) != NULL) {
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) continue;
        expect(strcmp(entry->d_name, attempt + 1) == 0, "only this attempt may appear in work ancestor");
        own++;
    }
    if (errno) fail("read work ancestor");
    expect(own == 1, "this attempt is present in work ancestor");
    if (closedir(dir) < 0) fail("close work ancestor");
    free(cwd);
}

static void write_all(int fd, const char *data, size_t size, const char *operation) {
    while (size) {
        ssize_t written = write(fd, data, size);
        if (written < 0) {
            if (errno == EINTR) continue;
            fail(operation);
        }
        if (written == 0) {
            fprintf(stderr, "%s: write returned 0 with %zu bytes remaining\n", operation, size);
            exit(1);
        }
        data += written;
        size -= (size_t)written;
    }
}

static void check_marker(const char *marker) {
    int fd = open("marker", O_RDONLY | O_CLOEXEC);
    if (fd < 0) fail("open marker");
    struct stat st;
    if (fstat(fd, &st) < 0) fail("fstat marker");
    size_t length = strlen(marker);
    expect(st.st_size >= 0 && (unsigned long long)st.st_size == length,
           "marker file length equals marker argument length");
    expect(length > 0, "marker argument must be nonempty for mmap");
    void *mapping = mmap(NULL, length, PROT_READ, MAP_PRIVATE, fd, 0);
    if (mapping == MAP_FAILED) fail("mmap marker");
    expect(memcmp(mapping, marker, length) == 0, "mmap marker bytes equal marker argument");
    if (munmap(mapping, length) < 0) fail("munmap marker");
    close_fd(fd);
}

static void check_exec(void) {
    pid_t child = fork();
    if (child < 0) fail("fork");
    if (child == 0) {
        execl("./probe", "./probe", "exec-child", (char *)NULL);
        fail("execl ./probe exec-child");
    }
    int status;
    pid_t result;
    do { result = waitpid(child, &status, 0); } while (result < 0 && errno == EINTR);
    if (result < 0) fail("waitpid exec-child");
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 37) {
        fprintf(stderr, "waitpid exec-child: status %#x; expected exit 37\n", status);
        exit(1);
    }
}

static void mutate(const char *marker) {
    int fd = open("copyup", O_RDWR | O_CLOEXEC);
    if (fd < 0) fail("open copyup");
    char data[6];
    ssize_t count = read(fd, data, sizeof(data));
    if (count < 0) fail("read copyup");
    expect(count == 5 && memcmp(data, "lower", 5) == 0, "copyup initially contains exactly lower");
    write_all(fd, "!", 1, "write copyup");
    close_fd(fd);
    if (rename("copyup", "renamed") < 0) fail("rename copyup to renamed");
    if (rename("input-dir", "moved") == 0) {
        fprintf(stderr, "rename input-dir to moved succeeded; expected EXDEV\n");
        exit(1);
    }
    if (errno != EXDEV) fail("rename input-dir to moved: expected EXDEV");
    if (unlink("whiteout") < 0) fail("unlink whiteout");
    struct stat st;
    if (lstat("whiteout", &st) == 0) {
        fprintf(stderr, "lstat whiteout succeeded after unlink; expected ENOENT\n");
        exit(1);
    }
    if (errno != ENOENT) fail("lstat whiteout: expected ENOENT");
    if (rmdir("directory") < 0) fail("rmdir directory");
    if (mkdir("action-directory", 0700) < 0) fail("mkdir action-directory");
    fd = open("action-directory/child", O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0) fail("open action-directory/child");
    write_all(fd, marker, strlen(marker), "write action-directory/child");
    close_fd(fd);
    if (rename("action-directory", "directory") < 0) fail("rename action-directory to directory");
    fd = open("empty", O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0) fail("open empty");
    close_fd(fd);
}

static void handshake(const char *name, const char *message, size_t length_bytes) {
    const char *tmp = getenv("TMPDIR");
    expect(tmp != NULL, "action TMPDIR is set");
    struct sockaddr_un address = { .sun_family = AF_UNIX };
    int length = snprintf(address.sun_path, sizeof(address.sun_path), "%s/%s", tmp, name);
    expect(length > 0 && (size_t)length < sizeof(address.sun_path), "proof socket path fits");
    int socket_fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (socket_fd < 0) fail("socket proof");
    if (connect(socket_fd, (struct sockaddr *)&address, sizeof(address)) < 0) fail("connect proof");
    write_all(socket_fd, message, length_bytes, "write proof");
    char ack;
    if (read(socket_fd, &ack, 1) != 1) fail("read proof acknowledgement");
    expect(ack == 'x', "proof acknowledgement byte");
    close_fd(socket_fd);
}

static void fault(void) {
    int fd = open("fault", O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno != EIO) fail("open fault: expected EIO");
    } else {
        char byte;
        ssize_t count = read(fd, &byte, 1);
        if (count >= 0) {
            fprintf(stderr, "read fault returned %zd; expected -1 EIO\n", count);
            exit(1);
        }
        if (errno != EIO) fail("read fault: expected EIO");
        close_fd(fd);
    }
    write_all(STDOUT_FILENO, "caught EIO\n", 11, "write stdout");
    handshake("vfs-proof.sock", "caught EIO", 10);
}

enum { PRESSURE_FILES = 2048, PRESSURE_MAPPINGS = 4096, PRESSURE_THREADS = 320 };

struct pressure_thread {
    unsigned int index;
    const unsigned char **mappings;
    pthread_barrier_t *barrier;
};

static void check_pthread(int result, const char *operation) {
    if (result != 0) {
        errno = result;
        fail(operation);
    }
}

static void *touch_pressure(void *argument) {
    struct pressure_thread *thread = argument;
    int result = pthread_barrier_wait(thread->barrier);
    if (result != 0 && result != PTHREAD_BARRIER_SERIAL_THREAD) {
        check_pthread(result, "pthread_barrier_wait");
    }
    for (unsigned int i = thread->index; i < PRESSURE_MAPPINGS; i += PRESSURE_THREADS) {
        unsigned int value = i < PRESSURE_FILES ? i : 0;
        expect(thread->mappings[i][0] == (value & 0xff) &&
               thread->mappings[i][1] == (value >> 8), "pressure mapping bytes");
    }
    return NULL;
}

static void pressure(void) {
    const unsigned char *mappings[PRESSURE_MAPPINGS];
    for (unsigned int i = 0; i < PRESSURE_MAPPINGS; i++) {
        char path[sizeof("mmap-0000")];
        unsigned int value = i < PRESSURE_FILES ? i : 0;
        int length = snprintf(path, sizeof(path), "mmap-%04u", value);
        expect(length == (int)sizeof(path) - 1, "pressure file name fits");
        int fd = open(path, O_RDONLY | O_CLOEXEC);
        if (fd < 0) fail("open pressure file");
        struct stat st;
        if (fstat(fd, &st) < 0) fail("fstat pressure file");
        expect(st.st_size == 2, "pressure file length is two bytes");
        void *mapping = mmap(NULL, 2, PROT_READ, MAP_PRIVATE, fd, 0);
        if (mapping == MAP_FAILED) fail("mmap pressure file");
        mappings[i] = mapping;
        close_fd(fd);
    }

    pthread_barrier_t barrier;
    check_pthread(pthread_barrier_init(&barrier, NULL, PRESSURE_THREADS), "pthread_barrier_init");
    pthread_attr_t attributes;
    check_pthread(pthread_attr_init(&attributes), "pthread_attr_init");
    check_pthread(pthread_attr_setstacksize(&attributes, 64 * 1024), "pthread_attr_setstacksize");
    pthread_t threads[PRESSURE_THREADS];
    struct pressure_thread arguments[PRESSURE_THREADS];
    for (unsigned int i = 0; i < PRESSURE_THREADS; i++) {
        arguments[i] = (struct pressure_thread){ i, mappings, &barrier };
        check_pthread(pthread_create(&threads[i], &attributes, touch_pressure, &arguments[i]),
                      "pthread_create");
    }
    check_pthread(pthread_attr_destroy(&attributes), "pthread_attr_destroy");
    for (unsigned int i = 0; i < PRESSURE_THREADS; i++) {
        check_pthread(pthread_join(threads[i], NULL), "pthread_join");
    }
    check_pthread(pthread_barrier_destroy(&barrier), "pthread_barrier_destroy");
    handshake("vfs-pressure.sock", "mapped", 6);
    for (unsigned int i = 0; i < PRESSURE_MAPPINGS; i++) {
        if (munmap((void *)mappings[i], 2) < 0) fail("munmap pressure file");
    }
}

int main(int argc, char **argv) {
    if (argc == 2 && strcmp(argv[1], "exec-child") == 0) return 37;
    if (argc == 2 && strcmp(argv[1], "pressure") == 0) {
        pressure();
        return 0;
    }
    if (argc == 2 && strcmp(argv[1], "fault") == 0) {
        fault();
        return 0;
    }
    if (argc != 5 || strcmp(argv[1], "normal") != 0 || argv[3][0] != '/' ||
        argv[4][0] != '/' || !argv[3][1] || !argv[4][1]) {
        fprintf(stderr, "usage: ./probe normal <marker> <absolute-host-attempt-root> <absolute-host-cache-root> | ./probe fault | ./probe pressure | ./probe exec-child\n");
        return 2;
    }
    check_fds();
    expect(getuid() != 0, "getuid() must be nonzero");
    inaccessible("/dev/fuse");
    const char *paths[] = {"/work/vfs-lower", "/work/vfs-upper", "/work/vfs-work",
                           "../vfs-lower", "../vfs-upper", "../vfs-work", argv[4]};
    for (size_t i = 0; i < sizeof(paths) / sizeof(paths[0]); i++) inaccessible(paths[i]);
    check_mounts(argv[4]);
    check_attempt_siblings(argv[3]);
    check_marker(argv[2]);
    check_exec();
    mutate(argv[2]);
    return 0;
}
