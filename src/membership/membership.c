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
void* handleAdd();
void* sendOk();
void* handleDel();
int handleNewViewAsMember();

void* handleMembership(void* input) {
  debug("============================================\n");
  debug("handleMembership: going to sleep for %lf seconds\n", ctx->startDelay);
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
  if (viewIdStr == NULL) {
    debug("joinGroup: view id string is NULL\n");
    return -1;
  }
  int viewId = atoi(viewIdStr);

  char* memberListStr = receivePacket(ctx->peers[0]->read_socket_fd);
  if (memberListStr == NULL) {
    debug("joinGroup: member lsit string is NULL\n");
    return -1;
  }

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
  fd_set masterFdSet, workingFdSet;
  int fdMax = -1;

  FD_ZERO(&masterFdSet);
  FD_ZERO(&workingFdSet);

  FD_SET(ctx->peers[0]->read_socket_fd, &masterFdSet);
  fdMax = ctx->peers[0]->read_socket_fd;

  while (1) {
    workingFdSet = masterFdSet;
    if (select(fdMax + 1, &workingFdSet, NULL, NULL, NULL) == -1) {
      perror("select");
      exit(4);
    }

    char* message = receivePacket(ctx->peers[0]->read_socket_fd);

    if (strcmp(message, "REQ") == 0) {
      handleReq();
    } else if (strcmp(message, "NEWVIEW") == 0) {
      handleNewViewAsMember();
    } else {
      debug("listenForViewChanges: Received unknown message \"%s\" from leader\n", message);
    }
  }
}

void* handleReq() {
  char* operationType = receivePacket(ctx->peers[0]->read_socket_fd);
  if (operationType == NULL) {
    debug("handleReq: NULL operation type\n");
    return NULL;
  }

  if (strcmp(operationType, "ADD") == 0) {
    handleAdd();
  } else if (strcmp(operationType, "DEL") == 0) {
    handleDel();
  } else {
    debug("handleReq: Received unknown REQ operation type \"%s\"", operationType);
  }

  return NULL;
}

void* handleAdd() {
  char* reqIdStr = receivePacket(ctx->peers[0]->read_socket_fd);
  if (reqIdStr == NULL) {
    debug("joinGroup: view id string is NULL\n");
    return NULL;
  }
  int reqId = atoi(reqIdStr);

  char* viewIdStr = receivePacket(ctx->peers[0]->read_socket_fd);
  if (viewIdStr == NULL) {
    debug("joinGroup: view id string is NULL\n");
    return NULL;
  }
  int viewId = atoi(viewIdStr);

  char* peerIdStr = receivePacket(ctx->peers[0]->read_socket_fd);
  if (peerIdStr == NULL) {
    debug("joinGroup: view id string is NULL\n");
    return NULL;
  }
  int peerId = atoi(peerIdStr);

  if (pendingMembership != NULL) {
    debug("handleAdd: There is another REQ (id: %d) pending (%s)!\n", pendingMembership->reqId, pendingMembership->operationType);
    exit(1);
  }

  pendingMembership = malloc(sizeof(struct PendingMembership));
  pendingMembership->operationType= "ADD";
  pendingMembership->reqId = reqId;
  pendingMembership->viewId = viewId;
  pendingMembership->peerId = peerId;

  sendOk();

  return NULL;
}

void* sendOk() {
  char* okPacket = createPacket("OK");
  if (okPacket == NULL) {
    debug("sendOk: okPacket is NULL\n");
    return NULL;
  }

  char reqIdStr[32];
  snprintf(reqIdStr, 32, "%d", pendingMembership->reqId);
  char* reqIdPacket = createPacket(reqIdStr);
  if (reqIdPacket == NULL) {
    debug("handleNewView: Failed to create req id packet");
    return NULL;
  }

  char viewIdStr[32];
  snprintf(viewIdStr, 32, "%d", pendingMembership->viewId);
  char* viewIdPacket = createPacket(viewIdStr);
  if (viewIdPacket == NULL) {
    debug("handleNewView: Failed to create view id packet");
    return NULL;
  }

  int numBytesSent;
  if ((numBytesSent = sendAll(ctx->peers[0]->write_socket_fd, okPacket, ctx->packetHeaderSize + strlen("OK"))) < 0) {
    debug("sendOk :sendAll: Failed to send ok packet. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  if ((numBytesSent = sendAll(ctx->peers[0]->write_socket_fd, reqIdPacket, strlen(reqIdPacket))) < 0) {
    debug("sendOk :sendAll: Failed to send reqId packet. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  if ((numBytesSent = sendAll(ctx->peers[0]->write_socket_fd, viewIdPacket, strlen(viewIdPacket))) < 0) {
    debug("sendOk :sendAll: Failed to send view id packet. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  return NULL;
}

void* handleDel() {
  // int netRequestId, netViewId, netPeerId;
  // int requestId, viewId, peerId;
  // char operationType[4];

  // memcpy(&netRequestId, buffer + offset, sizeof(int));
  // requestId = ntohl(netRequestId);
  // offset += sizeof(int);

  // memcpy(&netViewId, buffer + offset, sizeof(int));
  // viewId = ntohl(netViewId);
  // offset += sizeof(int);

  // memcpy(&netPeerId, buffer + offset, sizeof(int));
  // peerId = ntohl(netPeerId);

  // if (pendingMembership != NULL) {
  //   debug("handleDel: There is another REQ pending (%s)!\n", pendingMembership->operationType);
  //   exit(1);
  // }

  // pendingMembership = malloc(sizeof(struct PendingMembership));
  // pendingMembership->operationType = "DEL";
  // pendingMembership->peerId = peerId;
  // pendingMembership->reqId = requestId;
  // pendingMembership->viewId = viewId;

  return NULL;
}

int handleNewViewAsMember() {
  char* viewIdStr = receivePacket(ctx->peers[0]->read_socket_fd);
  if (viewIdStr == NULL) {
    debug("handleNewViewAsMember: view id string is NULL\n");
    return -1;
  }
  int viewId = atoi(viewIdStr);

  char* memberListStr = receivePacket(ctx->peers[0]->read_socket_fd);
  if (memberListStr == NULL) {
    debug("handleNewViewAsMember: member lsit string is NULL\n");
    return -1;
  }

  debug("handleNewViewAsMember: received view id: %d\n", viewId);
  debug("handleNewViewAsMember: received member string: %s\n", memberListStr);

  int numMembers = 0;
  int* memberList = parseCSVIntToArray(memberListStr, &numMembers);

  debug("handleNewViewAsMember: parsed member string, num members: %d\n", numMembers);

  ctx->view = NULL;

  int joined = 0;
  for (int i = 0; i < numMembers; i++) {
    if (memberList[i] == ctx->processId) {
      joined = 1;
    }

    appendMember(&(ctx->view), ctx->peers[memberList[i]]);
  }

  info("{peer_id:%d, view_id: %d, leader: 0, memb_list: [%s]}",
    pendingMembership->peerId,
    pendingMembership->viewId,
    toPrintableString(ctx->view)
  );

  free(pendingMembership);
  pendingMembership = NULL;

  return joined;
}
