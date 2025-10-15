#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>

#include <netdb.h>

#include <pthread.h>

#include "logger/logger.h"
#include "utils/utils.h"
#include "config/config.h"
#include "peers/peers.h"
#include "heartbeat/heartbeat.h"
#include "membership/membership.h"
#include "leadership/leadership.h"
#include "health/health.h"

int main(int argc, char const* argv[]) {
  info("Process started\n");

  initializeEnvVariables();
  debug("Successfully initialized context.\n");
  debug("============================================\n\n\n\n");

  debug("============================================\n");
  debug("Parsing CLI arguments.\n");
  parseArgs(argc, (char* const*)argv);
  debug("Successfully parsed CLI arguments.\n");
  debug("============================================\n\n\n\n");

  debug("============================================\n");
  debug("Parsing hosts file.\n");
  parseHostsfile();
  debug("Successfully parsed hosts file.\n");
  debug("============================================\n\n\n\n");

  if (ctx->numPeers == 0) {
    info("Hostsfile empty, no peers found.\n");
    return 0;
  }

  debug("============================================\n");
  debug("Starting heartbeats.\n");
  startHeartbeats();
  debug("Successfully started heartbeats.\n");
  debug("============================================\n\n\n\n");

  debug("============================================\n");
  debug("Starting Monitor therad.\n");
  pthread_t monitorThread;
  pthread_create(&monitorThread, NULL, monitor, NULL);
  pthread_detach(monitorThread);
  debug("Successfully started monitor thread.\n");
  debug("============================================\n\n\n\n");

  int unreachableCount = ctx->numPeers - 1;
  while (unreachableCount != 0) {
    sleep(ctx->backoffDuration);

    int count = 0;
    for (int i = 0; i < ctx->numPeers; i++) {
      if (i == ctx->processId) continue;

      if (ctx->peers[i]->alive == 0) {
        count += 1;
      }
    }

    unreachableCount = count;

    info("%d peers not yet healthy, main thread going to sleep\n", unreachableCount);
  }
  info("All peers healthy, main thread proceeding\n");

  struct addrinfo hints, *addrInfo;

  memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  if (getaddrinfo(NULL, ctx->port, &hints, &addrInfo) < 0) {
    perror("getaddrinfo");
    exit(EXIT_FAILURE);
  }

  debug("============================================\n");
  debug("Creating self socket.\n");
  int socketFd;
  if ((socketFd = bindToBest(addrInfo)) < 0) {
    perror("bindToBest");
    exit(1);
  }
  ctx->socketFd = socketFd;
  debug("Self socket created successfully\n");
  debug("============================================\n\n\n\n");

  debug("============================================\n");
  debug("Trying to listen.\n");
  if (listen(ctx->socketFd, ctx->backlog) < 0) {
    perror("listen");
    exit(EXIT_FAILURE);
  }
  debug("Listening successfully\n");
  debug("============================================\n\n\n\n");

  debug("============================================\n");
  pthread_t outboundConnectionsEstablishmentThread;
  pthread_create(&outboundConnectionsEstablishmentThread, NULL, dialPeers, NULL);
  pthread_detach(outboundConnectionsEstablishmentThread);
  debug("Successfully started thread to establish outbound connections\n");
  debug("============================================\n\n\n\n");

  debug("============================================\n");
  pthread_t inboundConnectionsEstablishmentThread;
  pthread_create(&inboundConnectionsEstablishmentThread, NULL, acceptConnections, NULL);
  pthread_detach(inboundConnectionsEstablishmentThread);
  debug("Successfully started thread to establish inbound connections\n");
  debug("============================================\n\n\n\n");

  while (ctx->outboundConnections != ctx->numPeers - 1 || ctx->inboundConnections != ctx->numPeers - 1) {
    info("All connections not yet formed. outbound: %d, inbound: %d. Main thread going to sleep.\n", ctx->outboundConnections, ctx->inboundConnections);
    sleep(ctx->backoffDuration);
  }

  info("READY! Establishied inbound and outbound connections with all peers\n");

  while (1) {
    if (ctx->processId == ctx->leaderId) {
      debug("============================================\n");
      debug("Handling Leadership\n");
      handleLeadership(NULL);
      debug("Successfully started handle leadership\n");
      debug("============================================\n\n\n\n");
    } else {
      debug("============================================\n");
      debug("Handling Membership\n");
      handleMembership(NULL);
      debug("Successfully started handle Membership\n");
      debug("============================================\n\n\n\n");
    }
  }

  debug("============================================\n");
  debug("Wrapping up\n");
  close(ctx->socketFd);
  freeaddrinfo(addrInfo);
  freePeers(ctx->peers);
  debug("Processs finished\n");
  debug("============================================\n\n\n\n");

  return 0;
}
