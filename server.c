/*
 * server.c
 * Multithreaded TCP logging server.
 *
 * Each client connection is handled by a separate thread. The received
 * log entries are inserted in a shared-memory buffer, ordered first by
 * priority (ERROR, INFO, DEBUG) and then by timestamp. A writer thread
 * periodically transfers the buffer contents to system_logs.txt.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MSG_LEN 256
#define WRITER_INTERVAL 2
#define MAX_MESSAGES_PER_CLIENT 100000U

/* One log entry sent by a client. */
typedef struct {
    time_t timestamp;
    int priority;               /* 0=DEBUG, 1=INFO, 2=ERROR */
    char message[MSG_LEN];
} log_entry;

/* Shared-memory region: current number of entries followed by the array. */
typedef struct {
    int count;
    log_entry entries[];
} shm_region;

static int max_logs;
static int listen_fd = -1;
static volatile int running = 1;
static shm_region *shm = NULL;

/*
 * sem_mutex protects the shared-memory region.
 * sem_space counts the free positions and blocks producers when it is full.
 * sem_data is an event that wakes the writer immediately when the buffer
 * becomes full (and also during shutdown).
 */
static sem_t sem_mutex;
static sem_t sem_space;
static sem_t sem_data;

static int sem_wait_nointr(sem_t *sem)
{
    int rc;
    do {
        rc = sem_wait(sem);
    } while (rc == -1 && errno == EINTR);
    return rc;
}

/* Receive exactly len bytes, unless the peer closes or an error occurs. */
static ssize_t recv_all(int fd, void *buffer, size_t len)
{
    size_t received = 0;
    char *p = buffer;

    while (received < len) {
        ssize_t n = recv(fd, p + received, len - received, 0);
        if (n == 0)
            return (ssize_t)received;
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        received += (size_t)n;
    }

    return (ssize_t)received;
}

/* Send exactly len bytes, unless an error occurs. */
static int send_all(int fd, const void *buffer, size_t len)
{
    size_t sent = 0;
    const char *p = buffer;

    while (sent < len) {
        ssize_t n = send(fd, p + sent, len - sent, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        sent += (size_t)n;
    }

    return 0;
}

/*
 * Insert one entry while preserving:
 *   1. descending priority: ERROR(2), INFO(1), DEBUG(0)
 *   2. ascending timestamp among entries of the same priority
 * Must be called while sem_mutex is held.
 */
static void insert_log(const log_entry *entry)
{
    int n = shm->count;
    int pos = 0;

    while (pos < n) {
        const log_entry *current = &shm->entries[pos];

        if (current->priority < entry->priority)
            break;
        if (current->priority == entry->priority &&
            current->timestamp > entry->timestamp)
            break;
        pos++;
    }

    memmove(&shm->entries[pos + 1], &shm->entries[pos],
            (size_t)(n - pos) * sizeof(log_entry));
    shm->entries[pos] = *entry;
    shm->count++;
}

/* Copy the current shared-memory contents and append them to the log file. */
static void flush_logs(void)
{
    log_entry *buffer = NULL;
    int n = 0;

    if (sem_wait_nointr(&sem_mutex) == -1)
        return;

    n = shm->count;
    if (n > 0) {
        buffer = malloc((size_t)n * sizeof(log_entry));
        if (buffer != NULL) {
            memcpy(buffer, shm->entries, (size_t)n * sizeof(log_entry));
            shm->count = 0;
        }
    }

    sem_post(&sem_mutex);

    if (n == 0)
        return;

    if (buffer == NULL) {
        fprintf(stderr, "[writer] memory allocation failed; retrying later\n");
        return;
    }

    /* Every removed entry creates one new free position. */
    for (int i = 0; i < n; i++)
        sem_post(&sem_space);

    FILE *file = fopen("system_logs.txt", "a");
    if (file == NULL) {
        perror("fopen system_logs.txt");
        free(buffer);
        return;
    }

    static const char *priority_names[] = {"DEBUG", "INFO", "ERROR"};

    for (int i = 0; i < n; i++) {
        char timestamp_text[32];
        struct tm tm_value;

        localtime_r(&buffer[i].timestamp, &tm_value);
        strftime(timestamp_text, sizeof(timestamp_text),
                 "%Y-%m-%d %H:%M:%S", &tm_value);

        int p = buffer[i].priority;
        const char *name = (p >= 0 && p <= 2) ? priority_names[p] : "UNKNOWN";
        fprintf(file, "[%s] [%-5s] %s\n",
                timestamp_text, name, buffer[i].message);
    }

    fclose(file);
    printf("[writer] wrote %d entries to system_logs.txt\n", n);
    fflush(stdout);
    free(buffer);
}

/*
 * Writer thread: flush every WRITER_INTERVAL seconds, or immediately when
 * the shared-memory buffer becomes full.
 */
static void *writer_thread(void *arg)
{
    (void)arg;

    while (running) {
        struct timespec deadline;
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_sec += WRITER_INTERVAL;

        int rc;
        do {
            rc = sem_timedwait(&sem_data, &deadline);
        } while (rc == -1 && errno == EINTR && running);

        if (!running)
            break;

        if (rc == 0 || errno == ETIMEDOUT)
            flush_logs();
        else
            break;
    }

    /* Mandatory final flush during graceful shutdown. */
    flush_logs();
    return NULL;
}

/* One handler per TCP connection. */
static void *handler_thread(void *arg)
{
    int fd = *(int *)arg;
    free(arg);

    uint32_t network_count;
    if (recv_all(fd, &network_count, sizeof(network_count)) !=
        (ssize_t)sizeof(network_count)) {
        fprintf(stderr, "[handler] failed to receive message count\n");
        close(fd);
        return NULL;
    }

    uint32_t message_count = ntohl(network_count);
    if (message_count == 0 || message_count > MAX_MESSAGES_PER_CLIENT) {
        fprintf(stderr, "[handler] invalid message count: %u\n", message_count);
        close(fd);
        return NULL;
    }

    uint32_t accepted = 0;

    for (uint32_t i = 0; i < message_count; i++) {
        log_entry entry;

        if (recv_all(fd, &entry, sizeof(entry)) != (ssize_t)sizeof(entry)) {
            fprintf(stderr, "[handler] incomplete log message\n");
            break;
        }

        if (entry.priority < 0 || entry.priority > 2) {
            fprintf(stderr, "[handler] ignored invalid priority %d\n",
                    entry.priority);
            continue;
        }
        entry.message[MSG_LEN - 1] = '\0';

        /* Wait here while shared memory is full. */
        if (sem_wait_nointr(&sem_space) == -1)
            break;
        if (sem_wait_nointr(&sem_mutex) == -1) {
            sem_post(&sem_space);
            break;
        }

        insert_log(&entry);

        /* A full buffer must be written immediately to unblock producers. */
        if (shm->count == max_logs)
            sem_post(&sem_data);

        sem_post(&sem_mutex);
        accepted++;
    }

    /* The client exits only after the server has placed every message in shm. */
    uint32_t network_accepted = htonl(accepted);
    (void)send_all(fd, &network_accepted, sizeof(network_accepted));
    close(fd);
    return NULL;
}

/* Dedicated signal thread for deterministic SIGINT/SIGTERM shutdown. */
static void *signal_thread(void *arg)
{
    sigset_t *set = arg;
    int signal_number;

    if (sigwait(set, &signal_number) == 0) {
        (void)signal_number;
        running = 0;

        if (listen_fd >= 0) {
            shutdown(listen_fd, SHUT_RDWR);
            close(listen_fd);
            listen_fd = -1;
        }

        /* Wake the writer so it can perform the final flush. */
        sem_post(&sem_data);
    }

    return NULL;
}

int main(int argc, char *argv[])
{
    if (argc != 3) {
        fprintf(stderr, "usage: %s PORT MAX_LOGS\n", argv[0]);
        return EXIT_FAILURE;
    }

    char *end = NULL;
    long port_value = strtol(argv[1], &end, 10);
    if (*argv[1] == '\0' || *end != '\0' || port_value < 1 || port_value > 65535) {
        fprintf(stderr, "invalid PORT: %s\n", argv[1]);
        return EXIT_FAILURE;
    }

    end = NULL;
    long max_logs_value = strtol(argv[2], &end, 10);
    if (*argv[2] == '\0' || *end != '\0' || max_logs_value < 1 ||
        max_logs_value > 1000000) {
        fprintf(stderr, "invalid MAX_LOGS: %s\n", argv[2]);
        return EXIT_FAILURE;
    }
    max_logs = (int)max_logs_value;

    size_t shm_size = sizeof(shm_region) +
                      (size_t)max_logs * sizeof(log_entry);
    shm = mmap(NULL, shm_size, PROT_READ | PROT_WRITE,
               MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (shm == MAP_FAILED) {
        perror("mmap");
        return EXIT_FAILURE;
    }
    shm->count = 0;

    if (sem_init(&sem_mutex, 0, 1) == -1 ||
        sem_init(&sem_space, 0, (unsigned)max_logs) == -1 ||
        sem_init(&sem_data, 0, 0) == -1) {
        perror("sem_init");
        munmap(shm, shm_size);
        return EXIT_FAILURE;
    }

    /* Block termination signals in all threads; signal_thread handles them. */
    sigset_t signal_set;
    sigemptyset(&signal_set);
    sigaddset(&signal_set, SIGINT);
    sigaddset(&signal_set, SIGTERM);
    if (pthread_sigmask(SIG_BLOCK, &signal_set, NULL) != 0) {
        fprintf(stderr, "pthread_sigmask failed\n");
        return EXIT_FAILURE;
    }

    pthread_t writer_tid;
    if (pthread_create(&writer_tid, NULL, writer_thread, NULL) != 0) {
        fprintf(stderr, "failed to create writer thread\n");
        return EXIT_FAILURE;
    }

    listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        perror("socket");
        running = 0;
        sem_post(&sem_data);
        pthread_join(writer_tid, NULL);
        return EXIT_FAILURE;
    }

    int option = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &option, sizeof(option));

    struct sockaddr_in address;
    memset(&address, 0, sizeof(address));
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons((uint16_t)port_value);

    if (bind(listen_fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        perror("bind");
        close(listen_fd);
        running = 0;
        sem_post(&sem_data);
        pthread_join(writer_tid, NULL);
        return EXIT_FAILURE;
    }

    if (listen(listen_fd, 128) < 0) {
        perror("listen");
        close(listen_fd);
        running = 0;
        sem_post(&sem_data);
        pthread_join(writer_tid, NULL);
        return EXIT_FAILURE;
    }

    pthread_t signal_tid;
    if (pthread_create(&signal_tid, NULL, signal_thread, &signal_set) != 0) {
        fprintf(stderr, "failed to create signal thread\n");
        close(listen_fd);
        running = 0;
        sem_post(&sem_data);
        pthread_join(writer_tid, NULL);
        return EXIT_FAILURE;
    }

    printf("[server] listening on port %ld, MAX_LOGS=%d\n",
           port_value, max_logs);
    fflush(stdout);

    pthread_t *handlers = NULL;
    size_t handler_count = 0;
    size_t handler_capacity = 0;

    while (running) {
        int fd = accept(listen_fd, NULL, NULL);
        if (fd < 0) {
            if (!running)
                break;
            if (errno == EINTR)
                continue;
            perror("accept");
            pthread_kill(signal_tid, SIGTERM);
            break;
        }

        int *thread_fd = malloc(sizeof(*thread_fd));
        if (thread_fd == NULL) {
            fprintf(stderr, "malloc failed for client descriptor\n");
            close(fd);
            continue;
        }
        *thread_fd = fd;

        if (handler_count == handler_capacity) {
            size_t new_capacity = handler_capacity == 0 ? 16 : handler_capacity * 2;
            pthread_t *new_handlers = realloc(
                handlers, new_capacity * sizeof(*new_handlers));
            if (new_handlers == NULL) {
                fprintf(stderr, "realloc failed for handler list\n");
                free(thread_fd);
                close(fd);
                continue;
            }
            handlers = new_handlers;
            handler_capacity = new_capacity;
        }

        if (pthread_create(&handlers[handler_count], NULL,
                           handler_thread, thread_fd) != 0) {
            fprintf(stderr, "failed to create handler thread\n");
            free(thread_fd);
            close(fd);
            continue;
        }
        handler_count++;
    }

    /* All clients have acknowledged completion before the script sends SIGTERM. */
    for (size_t i = 0; i < handler_count; i++)
        pthread_join(handlers[i], NULL);
    free(handlers);

    running = 0;
    sem_post(&sem_data);
    pthread_join(writer_tid, NULL);
    pthread_join(signal_tid, NULL);

    sem_destroy(&sem_mutex);
    sem_destroy(&sem_space);
    sem_destroy(&sem_data);
    munmap(shm, shm_size);

    return EXIT_SUCCESS;
}
