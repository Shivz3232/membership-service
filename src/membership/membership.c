#include "membership.h"

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>

#include "../logger/logger.h"
#include "../config/config.h"
#include "../utils/utils.h"
#include "../view/view.h"

struct PendingMembership {
  char* operationType;
  int viewId;
  int peerId;
  int reqId;
};

struct PendingMembership* pendingMembership = NULL;

int joinGroup();
void* listenForViewChanges();
void* handleReq();
void* handleAdd(char*, size_t);
void* sendOk();
void* handleDel(char*, size_t);
void* handleNewViewAsMember();

void* handleMembership(void* input) {
  debug("============================================\n");
  debug("handleMembership: going to sleep for %d seconds\n", ctx->startDelay);
  sleep(ctx->startDelay);
  debug("handleMembership: Woke up\n");
  debug("============================================\n\n\n\n");

  debug("============================================\n");
  debug("handleMembership: joining group\n");
  if (joinGroup() < 1) {
    debug("handleMembership: Failed to join group\n");
    debug("============================================\n\n\n\n");
    return NULL;
  };
  debug("handleMembership: Successfully joined group\n");
  debug("============================================\n\n\n\n");

  debug("============================================\n");
  debug("handleMembership: starting listening for view changes\n");
  listenForViewChanges();
  debug("handleMembership: finisehd listening for view changes\n");
  debug("============================================\n\n\n\n");

  return NULL;
}

int joinGroup() {
  char* joinPacket = createPacket("JOIN");
  int numBytesSent;
  if ((numBytesSent = sendAll(ctx->peers[0]->write_socket_fd, joinPacket, ctx->packetHeaderSize + strlen("JOIN"))) < 0) {
    debug("sendAll: Failed. numBytesSent: %d\n", numBytesSent);
    return -1;
  }

  if (numBytesSent == 0) {
    debug("Nothing was sent (JOIN). numBytesSent is 0!!\n");
  } else if (numBytesSent < ctx->packetHeaderSize + strlen("JOIN")) {
    debug("Partial join request was sent!!\n");
  } else {
    debug("Requested to join successfully (sent %d bytes).\n", numBytesSent);
  }

  char* newView = receivePacket(ctx->peers[0]->read_socket_fd);
  if (newView == NULL) {
    debug("joinGroup: receivePacket newView Failed!\n");
    return -1;
  }

  if (strcmp(newView, "NEWVIEW") != 0) {
    debug("joinGroup: Received malformed newView message\n");
    return -1;
  } else {
    debug("joinGroup: Received NEWVIEW message\n");
  }

  char* viewIdStr = receivePacket(ctx->peers[0]->read_socket_fd);
  int viewId = atoi(viewIdStr);
  char* memberListStr = receivePacket(ctx->peers[0]->read_socket_fd);

  debug("joinGroup: received view id: %d\n", viewId);
  debug("joinGroup: received member string: %s\n", memberListStr);

  int numMembers = 0;
  int* memberList = parseCSVIntToArray(memberListStr, &numMembers);

  debug("joinGroup: parsed member string, num members: %d\n", numMembers);

  int joined = 0;
  for (int i = 0; i < numMembers; i++) {
    if (memberList[i] == ctx->processId) {
      joined = 1;
    }

    appendMember(&(ctx->view), ctx->peers[memberList[i]]);
  }

  return joined;
}

void* listenForViewChanges() {
  fd_set fdSet;
  int fdMax = -1;

  FD_ZERO(&fdSet);

  FD_SET(ctx->peers[0]->read_socket_fd, &fdSet);
  fdMax = ctx->peers[0]->read_socket_fd;

  while (1) {
    if (select(fdMax + 1, &fdSet, NULL, NULL, NULL) == -1) {
      perror("select");
      exit(4);
    }

    char* message = receivePacket(ctx->peers[0]->read_socket_fd);

    if (strcmp(message, "REQ") == 0) {
      handleReq();
    } else if (strcmp(message, "NEWVIEW")) {
      handleNewViewAsMember();
    } else {
      debug("listenForViewChanges: Received unknown message \"%s\" from leader\n", message);
    }
  }
}

void* handleReq() {
  char* buffer = receivePacket(ctx->peers[0]->read_socket_fd);
  if (buffer == NULL) {
    debug("handleReq: Failed to receive REQ packet\n");
    return NULL;
  }

  char* operationType = malloc(sizeof(char) * 4);

  size_t offset = 0;

  memcpy(operationType, buffer + offset, sizeof(*operationType));
  operationType[sizeof(operationType) - 1] = '\0'; // ensure null-termination
  offset += sizeof(operationType);

  if (strcmp(pendingMembership->operationType, operationType) != 0) {
    debug("handleReq: received different (%s) REQ than the one pending (%s)!\n", operationType, pendingMembership->operationType);
    exit(1);
  }

  if (strcmp(operationType, "ADD") == 0) {
    handleAdd(buffer, offset);
  } else if (strcmp(operationType, "DEL") == 0) {
    handleDel(buffer, offset);
  } else if (strcmp(operationType, "NEWVIEW") == 0) {
    handleNewViewAsMember();
  } else {
    debug("handleReq: Received unknown REQ operation type \"%s\"", operationType);
  }

  return NULL;
}

void* handleAdd(char* buffer, size_t offset) {
  int netRequestId, netViewId, netPeerId;
  int requestId, viewId, peerId;
  char operationType[4];

  memcpy(&netRequestId, buffer + offset, sizeof(int));
  requestId = ntohl(netRequestId);
  offset += sizeof(int);

  memcpy(&netViewId, buffer + offset, sizeof(int));
  viewId = ntohl(netViewId);
  offset += sizeof(int);

  memcpy(&netPeerId, buffer + offset, sizeof(int));
  peerId = ntohl(netPeerId);

  if (pendingMembership != NULL) {
    debug("handleAdd: There is another REQ pending (%s)!\n", pendingMembership->operationType);
    exit(1);
  }

  pendingMembership = malloc(sizeof(struct PendingMembership));
  strcpy(pendingMembership->operationType, "ADD");
  pendingMembership->peerId = peerId;
  pendingMembership->reqId = requestId;
  pendingMembership->viewId = viewId;

  sendOk();

  return NULL;
}

void* sendOk() {
  // Send the REQ message with operation type ADD
  char* buffer = malloc(ctx->maxMessageSize);

  char* operationType = malloc(sizeof(char) * 3);
  strcpy(operationType, "OK");
  int netRequestId = htonl(pendingMembership->reqId);
  int netViewId = htonl(pendingMembership->viewId);

  size_t offset = 0;

  memset(buffer + offset, 0, sizeof(operationType));
  strncpy(buffer + offset, operationType, sizeof(operationType) - 1);
  offset += sizeof(operationType);

  memcpy(buffer + offset, &netRequestId, sizeof(int));
  offset += sizeof(int);

  memcpy(buffer + offset, &netViewId, sizeof(int));
  offset += sizeof(int);

  char* okDetailsPacket = createPacket(buffer);
  char* okPacket = createPacket("OK");

  int numBytesSent;
  if ((numBytesSent = sendAll(ctx->peers[0]->write_socket_fd, okPacket, ctx->packetHeaderSize + strlen("OK"))) < 0) {
    debug("sendOk :sendAll: Failed to send ok packet. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  if (numBytesSent == 0) {
    debug("Nothing was sent (OK). numBytesSent is 0!!\n");
  } else if (numBytesSent < ctx->packetHeaderSize + strlen("OK")) {
    debug("Partial OK was sent!!\n");
  } else {
    debug("OK sent successfully (sent %d bytes).\n", numBytesSent);
  }

  if ((numBytesSent = sendAll(ctx->peers[0]->write_socket_fd, okDetailsPacket, ctx->maxPacketSize)) < 0) {
    debug("sendOk :sendAll: Failed to send ok details packet. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  if (numBytesSent == 0) {
    debug("Nothing was sent (OK details). numBytesSent is 0!!\n");
  } else if (numBytesSent < ctx->maxPacketSize) {
    debug("Partial OK details was sent!!\n");
  } else {
    debug("OK details sent successfully (sent %d bytes).\n", numBytesSent);
  }

  return NULL;
}

void* handleDel(char* buffer, size_t offset) {
  int netRequestId, netViewId, netPeerId;
  int requestId, viewId, peerId;
  char operationType[4];

  memcpy(&netRequestId, buffer + offset, sizeof(int));
  requestId = ntohl(netRequestId);
  offset += sizeof(int);

  memcpy(&netViewId, buffer + offset, sizeof(int));
  viewId = ntohl(netViewId);
  offset += sizeof(int);

  memcpy(&netPeerId, buffer + offset, sizeof(int));
  peerId = ntohl(netPeerId);

  if (pendingMembership != NULL) {
    debug("handleDel: There is another REQ pending (%s)!\n", pendingMembership->operationType);
    exit(1);
  }

  pendingMembership = malloc(sizeof(struct PendingMembership));
  pendingMembership->operationType = "DEL";
  pendingMembership->peerId = peerId;
  pendingMembership->reqId = requestId;
  pendingMembership->viewId = viewId;

  return NULL;
}

void* handleNewViewAsMember() {
  char* buffer = receivePacket(ctx->peers[0]->read_socket_fd);
  if (buffer == NULL) {
    debug("hanldeNewView: NULL buffer\n");
    return NULL;
  }

  size_t offset = 0;

  int netViewId, viewId;
  memcpy(&netViewId, buffer + offset, sizeof(int));
  viewId = ntohl(netViewId);
  offset += sizeof(int);

  if (viewId != pendingMembership->viewId) {
    debug("handleNewViewAsMember: Received NEWVIEW for a different view (id: %d) than the one pending (id: %d)!\n", viewId, pendingMembership->viewId);
    exit(1);
  }

  freeMembers(ctx->view);

  int numMembers;
  int* memberList = parseCSVIntToArray(buffer + offset, &numMembers);
  int joined = 0;

  for (int i = 0; i < numMembers; i++) {
    if (memberList[i] == ctx->processId) {
      joined = 1;
    }

    appendMember(&(ctx->view), ctx->peers[memberList[i]]);
  }

  if (joined == 0) {
    debug("handleNewViewAsMember: New view doesn't contain me (%d) :(\n", ctx->processId + 1);
  }

  free(pendingMembership);

  return NULL;
}
