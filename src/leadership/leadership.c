#include "leadership.h"

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <arpa/inet.h>
#include <unistd.h>

#include "../config/config.h"
#include "../view/view.h"
#include "../logger/logger.h"
#include "../config/config.h"
#include "../utils/utils.h"

struct PendingLeadership {
  char* operationType;
  int viewId;
  int reqId;
  int peerId;
  int okCount;
};

void* handleJoin(int);
void* handleOk(int);
void* handleNewView();

struct PendingLeadership* pendingLeadership = NULL;
int requests = 0;

void* handleLeadership(void* input) {
  debug("============================================\n");
  debug("Adding myself to view\n");
  appendMember(&(ctx->view), ctx->peers[ctx->processId]);
  debug("Successfully added myself to the view\n");
  debug("============================================\n\n\n\n");

  fd_set fdSet;
  int fdMax = -1;

  FD_ZERO(&fdSet);

  debug("============================================\n");
  debug("Preparing FD SET\n");
  for (int i = 0; i < ctx->numPeers; i++) {
    if (i == ctx->processId) continue;

    FD_SET(ctx->peers[i]->read_socket_fd, &fdSet);

    if (ctx->peers[i]->read_socket_fd > fdMax) {
      fdMax = ctx->peers[i]->read_socket_fd;
    }
  }
  debug("Successfully prepared FD SET\n");
  debug("============================================\n\n\n\n");

  while (1) {
    debug("============================================\n");
    debug("Started polling\n");
    if (select(fdMax + 1, &fdSet, NULL, NULL, NULL) == -1) {
      perror("select");
      exit(EXIT_FAILURE);
    }
    debug("Finished polling\n");
    debug("============================================\n\n\n\n");

    for (int i = 0; i < ctx->numPeers; i++) {
      if (i == ctx->processId) continue;
      if (FD_ISSET(ctx->peers[i]->read_socket_fd, &fdSet) != 1) continue;

      debug("handleLeadership: received message from peer: %d\n", i + 1);

      char* message = receivePacket(ctx->peers[i]->read_socket_fd);
      if (message == NULL) {
        debug("handleLeadership: received NULL message\n");
        exit(1);
      }

      debug("handleLeadership: message: \"%s\"\n", message);

      if (strcmp(message, "JOIN") == 0) {
        debug("============================================\n");
        debug("Handling JOIN\n");
        handleJoin(i);
        debug("Successfully handled JOIN\n");
        debug("============================================\n\n\n\n");
      } else if (strcmp(message, "OK") == 0) {
        debug("============================================\n");
        debug("Handling OK\n");
        handleOk(i);
        debug("Successfully handled OK\n");
        debug("============================================\n\n\n\n");
      } else {
        debug("handleLeadership: Received unknown message from peer %d, \"%s\"\n", i + 1, message);
        exit(1);
      }
    }
  }

  return NULL;
}

void* handleJoin(int peerId) {
  if (pendingLeadership != NULL) {
    debug("handleJoin: received JOIN request while another one is pending (request id: %d)\n", pendingLeadership->reqId);
    return NULL;
  }
  requests += 1;

  debug("handleJoin: creating pending leadership obj\n");

  pendingLeadership = malloc(sizeof(struct PendingLeadership));

  pendingLeadership->operationType = "ADD"; // This has the null terminator
  pendingLeadership->reqId = requests;
  pendingLeadership->viewId = ctx->viewId + 1;
  pendingLeadership->peerId = peerId;
  pendingLeadership->okCount = 0;

  debug("handleJoin: Successfully created pending leadership obj with view id: %d, peer id: %d, request id: %d, operation type: %s\n",
    pendingLeadership->viewId,
    pendingLeadership->peerId + 1,
    pendingLeadership->reqId,
    pendingLeadership->operationType
  );

  debug("handleJoin: Creating REQ details");

  // Send the REQ message with operation type ADD
  char* buffer = malloc(ctx->maxMessageSize);

  int netRequestId = htonl(pendingLeadership->reqId);
  int netViewId = htonl(pendingLeadership->viewId);
  int netPeerId = htonl(pendingLeadership->peerId);

  size_t offset = 0;

  memset(buffer + offset, 0, sizeof(pendingLeadership->operationType));
  strncpy(buffer + offset, pendingLeadership->operationType, strlen(pendingLeadership->operationType));
  offset += sizeof(pendingLeadership->operationType);

  memcpy(buffer + offset, &netRequestId, sizeof(int));
  offset += sizeof(int);

  memcpy(buffer + offset, &netViewId, sizeof(int));
  offset += sizeof(int);

  memcpy(buffer + offset, &netPeerId, sizeof(int));
  offset += sizeof(int);

  char* reqDetailsPacket = createPacket(buffer);
  debug("handleJoin: Successfully created REQ details packet\n");

  char* reqPacket = createPacket("REQ");
  int sentCount = 0;
  for (Member* cur = ctx->view; cur != NULL; cur = cur->next) {
    if (cur->member->id == ctx->processId) continue;
    sentCount += 1;

    int numBytesSent;
    if ((numBytesSent = sendAll(cur->member->write_socket_fd, reqPacket, ctx->packetHeaderSize + strlen("REQ"))) < 0) {
      debug("handleJoin: sendAll: Failed to send reqPacket. numBytesSent: %d\n", numBytesSent);
      return NULL;
    }

    if (numBytesSent == 0) {
      debug("handleJoin: Nothing (REQ) was sent. numBytesSent is 0!!\n");
    } else if (numBytesSent < ctx->packetHeaderSize + strlen("REQ")) {
      debug("handleJoin: Partial REQ was sent!!\n");
    } else {
      debug("handleJoin: Successfully set REQ to peer %d (sent %d bytes).\n", cur->member->id + 1, numBytesSent);
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, reqDetailsPacket, ctx->maxPacketSize)) < 0) {
      debug("handleJoin: sendAll: Failed to send reqDetailsPacket. numBytesSent: %d\n", numBytesSent);
      return NULL;
    }

    if (numBytesSent == 0) {
      debug("handleJoin: Nothing (REQ details) was sent. numBytesSent is 0!!\n");
    } else if (numBytesSent < ctx->maxPacketSize) {
      debug("handleJoin: Partial REQ details was sent!!\n");
    } else {
      debug("handleJoin: Successfully sent REQ details to peer %d (sent %d bytes).\n", cur->member->id + 1, numBytesSent);
    }
  }

  debug("handleJoin: sent REQ to %d nodes in current view\n", sentCount);

  if (countMembers(ctx->view) - 1 == 0) {
    handleNewView();
  } // Else wait for OKs

  return NULL;
}

void* handleOk(int peerId) {
  char* buffer = receivePacket(ctx->peers[peerId]->read_socket_fd);
  if (buffer == NULL) {
    debug("handleOk: NULL buffer\n");
    return NULL;
  }

  int offset = 0;

  int netRequestId, netViewId;
  int requestId, viewId;

  memcpy(&netRequestId, buffer + offset, sizeof(int));
  requestId = ntohl(netRequestId);
  offset += sizeof(int);

  memcpy(&netViewId, buffer + offset, sizeof(int));
  viewId = ntohl(netViewId);
  offset += sizeof(int);

  if (requestId != pendingLeadership->reqId || viewId != pendingLeadership->viewId) {
    debug("handleOk: received OK from peer %d for request id %d, but pending request id was %d!\n", peerId + 1, requestId, pendingLeadership->reqId);
    return NULL;
  }

  pendingLeadership->okCount += 1;
  debug("handleOk: received OK from peer %d for request id %d\n", peerId + 1, pendingLeadership->reqId);

  if (pendingLeadership->okCount == countMembers(ctx->view) - 1) {
    debug("handleOk: Received OK from all other members, sending NEWVIEW\n");
    handleNewView();
  }

  return NULL;
}

void* handleNewView() {
  debug("handleNewView: Updating view with peer %d\n", pendingLeadership->peerId + 1);
  appendMember(&ctx->view, ctx->peers[pendingLeadership->peerId]);
  debug("handleNewView: Successfully added peer %d to view\n", pendingLeadership->peerId + 1);

  char viewIdStr[32];
  snprintf(viewIdStr, 32, "%d", pendingLeadership->viewId);
  char* viewIdPacket = createPacket(viewIdStr);
  if (viewIdPacket == NULL) {
    debug("handleNewView: Failed to create view id packet");
    return NULL;
  }

  char* viewString = toTechnicalString(ctx->view);
  if (viewString == NULL) {
    debug("handleNewView: Failed to create view string\n");
    return NULL;
  }

  char* viewStringPacket = createPacket(viewString);
  if (viewStringPacket == NULL) {
    debug("handleNewView: Failed to create view string packet\n");
    return NULL;
  }

  char* newViewPacket = createPacket("NEWVIEW");
  int numBytesSent;
  for (Member* cur = ctx->view; cur != NULL; cur = cur->next) {
    if (cur->member->id == ctx->processId) continue;

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, newViewPacket, ctx->packetHeaderSize + strlen("NEWVIEW"))) < 0) {
      debug("handleJoin: sendAll: Failed to send newViewPacket. numBytesSent: %d\n", numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, viewIdPacket, strlen(viewIdPacket))) < 0) {
      debug("handleNewView: sendAll: Failed to send viewIdPacket. numBytesSent: %d\n", numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, viewStringPacket, strlen(viewStringPacket))) < 0) {
      debug("handleNewView: sendAll: Failed to send viewIdPacket. numBytesSent: %d\n", numBytesSent);
      return NULL;
    }
  }

  free(pendingLeadership);

  pendingLeadership = NULL;

  return NULL;
}
