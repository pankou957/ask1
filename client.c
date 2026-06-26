/*
 * client.c
 * Opens one TCP connection, creates 50 random log entries and sends them
 * to the server. It exits only after the server acknowledges all entries.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define ITERATIONS 50
#define MSG_LEN 256

typedef struct {
    time_t timestamp;
    int priority;               /* 0=DEBUG, 1=INFO, 2=ERROR */
    char message[MSG_LEN];
} log_entry;

static void random_string(char *buffer, size_t len)
{
    static const char characters[] =
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

    if (len == 0)
        return;

    for (size_t i = 0; i + 1 < len; i++)
        buffer[i] = characters[rand() % (sizeof(characters) - 1)];
    buffer[len - 1] = '\0';
}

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

int main(int argc, char *argv[])
{
    if (argc != 4) {
        fprintf(stderr, "usage: %s HOST PORT MAX_SLEEP_MS\n", argv[0]);
        return EXIT_FAILURE;
    }

    const char *host = argv[1];

    char *end = NULL;
    long port_value = strtol(argv[2], &end, 10);
    if (*argv[2] == '\0' || *end != '\0' || port_value < 1 || port_value > 65535) {
        fprintf(stderr, "invalid PORT: %s\n", argv[2]);
        return EXIT_FAILURE;
    }

    end = NULL;
    long max_sleep_value = strtol(argv[3], &end, 10);
    if (*argv[3] == '\0' || *end != '\0' || max_sleep_value < 0 ||
        max_sleep_value > 3600000) {
        fprintf(stderr, "invalid MAX_SLEEP_MS: %s\n", argv[3]);
        return EXIT_FAILURE;
    }

    srand((unsigned)(time(NULL) ^ getpid()));
    pid_t pid = getpid();

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("socket");
        return EXIT_FAILURE;
    }

    struct sockaddr_in address;
    memset(&address, 0, sizeof(address));
    address.sin_family = AF_INET;
    address.sin_port = htons((uint16_t)port_value);

    if (inet_pton(AF_INET, host, &address.sin_addr) != 1) {
        fprintf(stderr, "invalid IPv4 address: %s\n", host);
        close(fd);
        return EXIT_FAILURE;
    }

    if (connect(fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        perror("connect");
        close(fd);
        return EXIT_FAILURE;
    }

    /* Tell the handler how many log_entry structures will follow. */
    uint32_t network_count = htonl(ITERATIONS);
    if (send_all(fd, &network_count, sizeof(network_count)) == -1) {
        perror("send message count");
        close(fd);
        return EXIT_FAILURE;
    }

    for (int i = 0; i < ITERATIONS; i++) {
        log_entry entry;
        entry.timestamp = time(NULL);
        entry.priority = rand() % 3;
        random_string(entry.message, sizeof(entry.message));

        if (send_all(fd, &entry, sizeof(entry)) == -1) {
            perror("send log entry");
            close(fd);
            return EXIT_FAILURE;
        }

        printf("Client %d sent log with priority %d\n", pid, entry.priority);
        fflush(stdout);

        if (max_sleep_value > 0) {
            useconds_t delay =
                (useconds_t)(rand() % (max_sleep_value + 1)) * 1000U;
            usleep(delay);
        }
    }

    uint32_t network_accepted;
    if (recv_all(fd, &network_accepted, sizeof(network_accepted)) !=
        (ssize_t)sizeof(network_accepted)) {
        fprintf(stderr, "Client %d did not receive server acknowledgement\n", pid);
        close(fd);
        return EXIT_FAILURE;
    }

    uint32_t accepted = ntohl(network_accepted);
    close(fd);

    if (accepted != ITERATIONS) {
        fprintf(stderr, "Client %d: server accepted %u of %d logs\n",
                pid, accepted, ITERATIONS);
        return EXIT_FAILURE;
    }

    printf("Client %d: server acknowledged all %d logs\n", pid, ITERATIONS);
    fflush(stdout);
    return EXIT_SUCCESS;
}
