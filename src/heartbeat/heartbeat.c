#include "heartbeat.h"

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>

#include <pthread.h>

#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#include "../logger/logger.h"
#include "../config/config.h"
#include "../utils/utils.h"

void* setupHeartbeatSocket();
void* sendHeartbeats(void*);
void* listenForHeartbeats(void*);
Peer* findPeer(struct sockaddr_in*, socklen_t*);

void* startHeartbeats() {
  setupHeartbeatSocket();

  debug("============================================\n");
  pthread_t heartbeatsSendingThread;
  pthread_create(&heartbeatsSendingThread, NULL, sendHeartbeats, NULL);
  pthread_detach(heartbeatsSendingThread);
  debug("Successfully started thread to send heartbeats\n");
  debug("============================================\n\n\n\n");

  debug("============================================\n");
  pthread_t heartbeatsListeningThread;
  pthread_create(&heartbeatsListeningThread, NULL, listenForHeartbeats, NULL);
  pthread_detach(heartbeatsListeningThread);
  debug("Successfully started thread to listen for heartbeats\n");
  debug("============================================\n\n\n\n");

  return NULL;
}

void* setupHeartbeatSocket() {
  struct addrinfo hints, *addrInfo;

  memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_DGRAM;
  hints.ai_flags = AI_PASSIVE;

  if (getaddrinfo(NULL, ctx->heartbeatPort, &hints, &addrInfo) < 0) {
    perror("getaddrinfo");
    exit(EXIT_FAILURE);
  }

  debug("============================================\n");
  debug("Creating heartbeat listening socket.\n");
  int socketFd;
  if ((socketFd = bindToBest(addrInfo)) < 0) {
    perror("bindToBest");
    exit(2);
  }
  ctx->heartbeatSocketFd = socketFd;
  debug("Heartbeat listening socket created successfully\n");
  debug("============================================\n\n\n\n");

  return NULL;
}

void* listenForHeartbeats(void* input) {
  fd_set fdSet;
  int fdMax = -1;

  FD_ZERO(&fdSet);

  FD_SET(ctx->heartbeatSocketFd, &fdSet);
  fdMax = ctx->heartbeatSocketFd;

  int heartbeatMessageSize = strlen(ctx->heartbeatMessage);

  while(ctx->alive) {
    if (select(fdMax + 1, &fdSet, NULL, NULL, NULL) == -1) {
      perror("select");
      exit(4);
    }

    char* message = malloc(heartbeatMessageSize);
    struct sockaddr_in sockAddrIn;
    socklen_t sockAddrLen = sizeof(sockAddrIn);

    int n = recvfrom(ctx->heartbeatSocketFd, message, heartbeatMessageSize, 0, (struct sockaddr*)&sockAddrIn, &sockAddrLen);

    Peer* peer = findPeer(&sockAddrIn, &sockAddrLen);
    if (peer == NULL) {
      debug("listenForHeartbeats: Unable to resolve sender.");
      continue;
    }

    if (n < 0) {
      perror("recvfrom");
      info("listenForHeartbeats: Erroneous message from peer %d\n", peer->id + 1);
    } else if (n == 0) {
      info("listenForHeartbeats: Peer %d closed connection while receiving!\n", peer->id + 1);
      continue;
    }

    time_t now = time(NULL);
    if (now == ((time_t) - 1)) {
      perror("time");
      exit(1);
    }

    peer->lastSeen = now;

    // debug("listenForHeartbeats: received hearbeat from peer %d\n", peer->id + 1);
  }

  return NULL;
}

void* sendHeartbeats(void* input) {
  int heartbeatMessageSize = strlen(ctx->heartbeatMessage);
  while (ctx->alive) {
    int sentCount = 0;
    // debug("sendHeartbeats: Sending hearbeats\n");
    for (int i = 0; i < ctx->numPeers; i++) {
      if (i == ctx->processId) continue;

      int numBytesSent;
      if ((numBytesSent = sendto(
        ctx->peers[i]->heartbeat_socket_fd,
        ctx->heartbeatMessage,
        heartbeatMessageSize,
        0,
        ctx->peers[i]->chosen_heartbeat_addr_info->ai_addr,
        ctx->peers[i]->chosen_heartbeat_addr_info->ai_addrlen
      )) < 0) {
        perror("sendAllUdp");
        exit(1);
      }

      if (numBytesSent == 0) {
        debug("sendHeartbeats: Nothing was sent as heartbeat to peer: %d. numBytesSent is 0!!\n", ctx->peers[i]->id + 1);
      } else if (numBytesSent < heartbeatMessageSize) {
        debug("sendHeartbeats: Partial heartbeat was sent to peer %d!!\n", ctx->peers[i]->id + 1);
      } else {
        sentCount += 1;
        // debug("sendHeartbeats: Heartbeat successfully to peer %d (sent %d bytes).\n", ctx->peers[i]->id + 1, numBytesSent);
      }
    }

    if (sentCount == ctx->numPeers - 1) {
      // debug("sendHeartbeats: All heartbeats sent successfully\n");
    } else {
      debug("sendHeartbeats: Heartbeats sent only to %d peers\n", sentCount);
    }

    // debug("sendHeartbeats: Going to sleep\n");
    sleep(ctx->heartbeatDelay);
    // debug("sendHeartbeats: Woke up\n");
  }

  return NULL;
}

Peer* findPeer(struct sockaddr_in* sockAddrIn, socklen_t* sockAddrLen) {
  char peerName[ctx->maxPeerNameSize];

  if (getnameinfo((struct sockaddr*)sockAddrIn, *sockAddrLen, peerName, ctx->maxPeerNameSize, NULL, 0, NI_NAMEREQD) < 0) {
    perror("getnameinfo");
    exit(EXIT_FAILURE);
  }

  // Reduce FQDN by trimming at the first dot
  char *dot = strchr(peerName, '.');
  if (dot) {
    *dot = '\0';
  }

  for (int i = 0; i < ctx->numPeers; i++) {
    if (strcmp(ctx->peers[i]->name, peerName) == 0) {
      return ctx->peers[i];
    }
  }

  return NULL;
}
