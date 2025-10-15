#include "health.h"

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <time.h>

#include "../logger/logger.h"
#include "../config/config.h"
#include "../leadership/leadership.h"

void* monitor(void* input) {
  int threshold = ctx->heartbeatDelay * 2;
  debug("monitor: Set threshold to %d\n", threshold);

  while(1) {
    sleep(threshold);

    time_t now = time(NULL);
    if (now == ((time_t) - 1)) {
      perror("time");
      exit(1);
    }

    time_t deadline = now - threshold;

    for (int i = 0; i < ctx->numPeers; i++) {
      if (i == ctx->processId) continue;

      if (ctx->peers[i]->lastSeen < deadline) {
        if (ctx->peers[i]->alive == 0) continue;

        debug("monitor: Peer %d unreachable\n", i + 1);

        if (i == ctx->leaderId) {
          info("{peer_id:%d, view_id: %d, leader: %d, message:\"peer %d (leader) unreachable\"}\n",
            i + 1,
            ctx->viewId,
            ctx->leaderId + 1,
            i + 1
          );

          if (ctx->processId == ctx->leaderId + 1) {
            ctx->takeOverLeadership = 1;
          }
          ctx->leaderId += 1;
        } else {
          info("{peer_id:%d, view_id: %d, leader: %d, message:\"peer %d unreachable\"}\n",
            i + 1,
            ctx->viewId,
            ctx->leaderId + 1,
            i + 1
          );
        }

        ctx->peers[i]->alive = 0;

        if (ctx->processId == ctx->leaderId && ctx->takeOverLeadership != 1 && ctx->alive == 1) {
          handleSeparation(ctx->peers[i]->id);
        }
      } else {
        if (ctx->peers[i]->alive == 1) continue;

        ctx->peers[i]->alive = 1;
        debug("monitor: Peer %d reachable\n", i + 1);
      }
    }
  }

  return NULL;
}
