#define _GNU_SOURCE

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <fcntl.h>
#include <unistd.h>

#include <signal.h>

#include <pthread.h>

#include <sys/socket.h>
#include <sys/types.h>

#include <arpa/inet.h>
#include <netinet/in.h>

#include <sys/time.h>

#define SERVER_BACKLOG 4096
#define THREAD_POOL_SIZE 16

#define QUEUE_CAPACITY 8192

#define RECV_BUFFER_SIZE 8192
#define SEND_TIMEOUT_SEC 5
#define RECV_TIMEOUT_SEC 5

#define MAX_KEEP_ALIVE_REQUESTS 100

static volatile sig_atomic_t g_running = 1;

/*==============================================================================
 HTML CONTENT
==============================================================================*/

static const char *HTML_PAGE = "<!DOCTYPE html>\n"
                               "<html>\n"
                               "<head>\n"
                               "  <meta charset=\"utf-8\">\n"
                               "  <title>POSIX Thread Pool Server</title>\n"
                               "  <style>\n"
                               "     body {\n"
                               "        font-family: Arial;\n"
                               "        background:#111;\n"
                               "        color:#eee;\n"
                               "        padding:40px;\n"
                               "     }\n"
                               "     h1 {\n"
                               "        color:#4CAF50;\n"
                               "     }\n"
                               "  </style>\n"
                               "</head>\n"
                               "<body>\n"
                               "  <h1>Multithreaded POSIX HTTP Server</h1>\n"
                               "  <p>Served entirely from memory.</p>\n"
                               "  <p>Thread pool architecture.</p>\n"
                               "</body>\n"
                               "</html>\n";

/*==============================================================================
 JOB QUEUE
==============================================================================*/

typedef struct {
  int sockets[QUEUE_CAPACITY];

  size_t head;
  size_t tail;
  size_t count;

  pthread_mutex_t mutex;

  pthread_cond_t not_empty;
  pthread_cond_t not_full;

} JobQueue;

static JobQueue g_queue;

/*==============================================================================
 SERVER STATS
==============================================================================*/

typedef struct {
  uint64_t total_connections;
  uint64_t total_requests;

  pthread_mutex_t mutex;

} ServerStats;

static ServerStats g_stats;

/*==============================================================================
 UTILITIES
==============================================================================*/

static void stats_init(void) {
  memset(&g_stats, 0, sizeof(g_stats));

  pthread_mutex_init(&g_stats.mutex, NULL);
}

static void stats_connection(void) {
  pthread_mutex_lock(&g_stats.mutex);

  g_stats.total_connections++;

  pthread_mutex_unlock(&g_stats.mutex);
}

static void stats_request(void) {
  pthread_mutex_lock(&g_stats.mutex);

  g_stats.total_requests++;

  pthread_mutex_unlock(&g_stats.mutex);
}

/*==============================================================================
 SIGNALS
==============================================================================*/

static void signal_handler(int sig) {
  (void)sig;
  g_running = 0;
}

/*==============================================================================
 SOCKET HELPERS
==============================================================================*/

static int set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);

  if (flags == -1)
    return -1;

  return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int set_socket_timeouts(int fd) {
  struct timeval tv;

  tv.tv_sec = RECV_TIMEOUT_SEC;
  tv.tv_usec = 0;

  if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) < 0) {
    return -1;
  }

  tv.tv_sec = SEND_TIMEOUT_SEC;

  if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) < 0) {
    return -1;
  }

  return 0;
}

static ssize_t send_all(int fd, const void *buffer, size_t length) {
  const char *ptr = buffer;

  size_t total = 0;

  while (total < length) {
    ssize_t n = send(fd, ptr + total, length - total, MSG_NOSIGNAL);

    if (n < 0) {
      if (errno == EINTR)
        continue;

      return -1;
    }

    if (n == 0)
      break;

    total += (size_t)n;
  }

  return (ssize_t)total;
}

/*==============================================================================
 QUEUE
==============================================================================*/

static void queue_init(JobQueue *q) {
  memset(q, 0, sizeof(*q));

  pthread_mutex_init(&q->mutex, NULL);

  pthread_cond_init(&q->not_empty, NULL);

  pthread_cond_init(&q->not_full, NULL);
}

static void queue_push(JobQueue *q, int client_fd) {
  pthread_mutex_lock(&q->mutex);

  while (q->count == QUEUE_CAPACITY && g_running) {
    pthread_cond_wait(&q->not_full, &q->mutex);
  }

  if (!g_running) {
    pthread_mutex_unlock(&q->mutex);

    close(client_fd);
    return;
  }

  q->sockets[q->tail] = client_fd;

  q->tail = (q->tail + 1) % QUEUE_CAPACITY;

  q->count++;

  pthread_cond_signal(&q->not_empty);

  pthread_mutex_unlock(&q->mutex);
}

static int queue_pop(JobQueue *q) {
  pthread_mutex_lock(&q->mutex);

  while (q->count == 0 && g_running) {
    pthread_cond_wait(&q->not_empty, &q->mutex);
  }

  if (q->count == 0 && !g_running) {
    pthread_mutex_unlock(&q->mutex);

    return -1;
  }

  int fd = q->sockets[q->head];

  q->head = (q->head + 1) % QUEUE_CAPACITY;

  q->count--;

  pthread_cond_signal(&q->not_full);

  pthread_mutex_unlock(&q->mutex);

  return fd;
}

/*==============================================================================
 HTTP
==============================================================================*/

static int parse_keep_alive(const char *request) {
  if (strstr(request, "Connection: close") ||
      strstr(request, "connection: close")) {
    return 0;
  }

  return 1;
}

static int request_is_get(const char *request) {
  return strncmp(request, "GET ", 4) == 0;
}

static void send_404(int fd) {
  static const char response[] = "HTTP/1.1 404 Not Found\r\n"
                                 "Content-Length: 13\r\n"
                                 "Content-Type: text/plain\r\n"
                                 "Connection: close\r\n"
                                 "\r\n"
                                 "404 Not Found";

  send_all(fd, response, sizeof(response) - 1);
}

static void send_405(int fd) {
  static const char response[] = "HTTP/1.1 405 Method Not Allowed\r\n"
                                 "Content-Length: 18\r\n"
                                 "Content-Type: text/plain\r\n"
                                 "Connection: close\r\n"
                                 "\r\n"
                                 "Method Not Allowed";

  send_all(fd, response, sizeof(response) - 1);
}

static void send_html(int fd, int keep_alive) {
  char header[2048];

  size_t html_len = strlen(HTML_PAGE);

  int n = snprintf(header, sizeof(header),

                   "HTTP/1.1 200 OK\r\n"
                   "Server: POSIX-ThreadPool\r\n"
                   "Content-Type: text/html; charset=utf-8\r\n"
                   "Content-Length: %zu\r\n"
                   "Connection: %s\r\n"
                   "\r\n",

                   html_len, keep_alive ? "keep-alive" : "close");

  send_all(fd, header, (size_t)n);

  send_all(fd, HTML_PAGE, html_len);
}

static void handle_client(int client_fd) {
  char buffer[RECV_BUFFER_SIZE + 1];

  int request_count = 0;

  while (g_running && request_count < MAX_KEEP_ALIVE_REQUESTS) {
    memset(buffer, 0, sizeof(buffer));

    ssize_t received = recv(client_fd, buffer, RECV_BUFFER_SIZE, 0);

    if (received <= 0)
      break;

    buffer[received] = 0;

    stats_request();

    int keep_alive = parse_keep_alive(buffer);

    if (!request_is_get(buffer)) {
      send_405(client_fd);
      break;
    }

    char *path = strchr(buffer, ' ');

    if (!path) {
      send_404(client_fd);
      break;
    }

    path++;

    char *end = strchr(path, ' ');

    if (!end) {
      send_404(client_fd);
      break;
    }

    *end = '\0';

    if (strcmp(path, "/") == 0) {
      send_html(client_fd, keep_alive);
    } else {
      send_404(client_fd);
    }

    request_count++;

    if (!keep_alive)
      break;
  }

  close(client_fd);
}

/*==============================================================================
 WORKERS
==============================================================================*/

static void *worker_thread(void *arg) {
  (void)arg;

  while (g_running) {
    int fd = queue_pop(&g_queue);

    if (fd < 0)
      break;

    handle_client(fd);
  }

  return NULL;
}

/*==============================================================================
 SERVER
==============================================================================*/

static int create_server_socket(uint16_t port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);

  if (fd < 0) {
    perror("socket");
    return -1;
  }

  int yes = 1;

  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

#ifdef SO_REUSEPORT
  setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes));
#endif

  struct sockaddr_in addr;

  memset(&addr, 0, sizeof(addr));

  addr.sin_family = AF_INET;

  addr.sin_port = htons(port);

  addr.sin_addr.s_addr = INADDR_ANY;

  if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    perror("bind");
    close(fd);
    return -1;
  }

  if (listen(fd, SERVER_BACKLOG) < 0) {
    perror("listen");
    close(fd);
    return -1;
  }

  set_nonblocking(fd);

  return fd;
}

/*==============================================================================
 MAIN
==============================================================================*/

int main(int argc, char **argv) {
  uint16_t port = 8080;

  char *env_port = getenv("PORT");

  if (env_port) {
    port = (uint16_t)atoi(env_port);
  } else if (argc > 1) {
    port = (uint16_t)atoi(argv[1]);
  }

  signal(SIGINT, signal_handler);
  signal(SIGTERM, signal_handler);

  stats_init();

  queue_init(&g_queue);

  pthread_t workers[THREAD_POOL_SIZE];

  for (int i = 0; i < THREAD_POOL_SIZE; ++i) {
    if (pthread_create(&workers[i], NULL, worker_thread, NULL) != 0) {
      fprintf(stderr, "pthread_create failed\n");

      return EXIT_FAILURE;
    }
  }

  int server_fd = create_server_socket(port);

  if (server_fd < 0)
    return EXIT_FAILURE;

  printf("Server listening on port %u\n", port);

  while (g_running) {
    struct sockaddr_in client_addr;

    socklen_t len = sizeof(client_addr);

    int client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &len);

    if (client_fd < 0) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        usleep(1000);
        continue;
      }

      if (errno == EINTR)
        continue;

      perror("accept");
      continue;
    }

    set_socket_timeouts(client_fd);

    stats_connection();

    queue_push(&g_queue, client_fd);
  }

  close(server_fd);

  pthread_mutex_lock(&g_queue.mutex);

  pthread_cond_broadcast(&g_queue.not_empty);

  pthread_cond_broadcast(&g_queue.not_full);

  pthread_mutex_unlock(&g_queue.mutex);

  for (int i = 0; i < THREAD_POOL_SIZE; ++i) {
    pthread_join(workers[i], NULL);
  }

  printf("\nConnections : %llu\n",
         (unsigned long long)g_stats.total_connections);

  printf("Requests    : %llu\n", (unsigned long long)g_stats.total_requests);

  return 0;
}
