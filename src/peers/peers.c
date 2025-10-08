#include "peers.h"

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>

#include <netdb.h>

#include "../logger/logger.h"
#include "../config/config.h"

void* populatePeerInfo(Peer* peer) {
  struct addrinfo hints, *addrInfo;

  memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_DGRAM;

  if (getaddrinfo(peer->name, ctx->heartbeatPort, &hints, &addrInfo) < 0) {
    perror("getaddrinfo");
    exit(EXIT_FAILURE);
  }

  peer->heartbeat_addr_info = addrInfo;

  int socketFd;
  for (struct addrinfo* p = addrInfo; p != NULL; p = p->ai_next) {
    if ((socketFd = socket(p->ai_family, p->ai_socktype, p->ai_protocol)) < 0) {
      perror("socket");
      continue;
    }

    peer->chosen_heartbeat_addr_info = p;
    peer->heartbeat_socket_fd = socketFd;

    break;
  }

  return NULL;
}

void* dialPeers(void* input) {
  for (int i = 0; i < ctx->numPeers; i++) {
    // Skip myself
    if (i == ctx->processId) {
      continue;
    }

    int retries = 0;
    int connected = 0;
    while (connected == 0 && retries < ctx->maxRetries) {
      struct addrinfo hints, *p;

      memset(&hints, 0, sizeof(hints));
      hints.ai_family = AF_INET;
      hints.ai_socktype = SOCK_STREAM;

      if (getaddrinfo(ctx->peers[i]->name, ctx->port, &hints, &ctx->peers[i]->write_addr_info) < 0) {
        perror("getaddrinfo");
        retries += 1;
        sleep(ctx->backoffDuration);
        debug("Retrying to connect to %s\n", ctx->peers[i]->name);
        continue;
      }

      int yes = 1;
      int socket_fd;
      for (p = ctx->peers[i]->write_addr_info; p != NULL; p = p->ai_next) {
        if ((socket_fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol)) < 0) {
          perror("socket");
          continue;
        }

        debug("Attempting connection to %s\n", ctx->peers[i]->name);

        if (connect(socket_fd, p->ai_addr, p->ai_addrlen) < 0) {
          perror("connect");
          close(socket_fd);
          continue;
        }

        // Use this connection only for writing.
        shutdown(socket_fd, SHUT_RD);

        debug("Successful outbound connection to %s\n", ctx->peers[i]->name);

        break;
      }

      if (!p) {
        debug("Failed to connect to %s. Tried %d times. Sleeping.\n", ctx->peers[i]->name, retries + 1);
        retries += 1;
        sleep(ctx->backoffDuration);
        debug("Retrying to connect to %s\n", ctx->peers[i]->name);
        continue;
      }

      ctx->peers[i]->write_socket_fd = socket_fd;
      ctx->peers[i]->write_chosen_addr_info = p;

      ctx->outboundConnections += 1;

      connected = 1;
    }
  }

  return NULL;
}

void freePeers(Peer* peers[]) {
  if (!peers) return;

  for (int i = 0; i < ctx->maxPeers; i++) {
      if (peers[i]) {
          free(peers[i]->name);
          free(peers[i]);
      }
  }

  free(peers);
}
