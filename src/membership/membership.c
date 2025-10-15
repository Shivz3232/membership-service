#include "membership.h"

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>

#include <pthread.h>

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
void* crash(void*);
void* handleNewLeader();
void* sendNothing();
void* sendPendingMembership();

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
  if ((numBytesSent = sendAll(ctx->peers[ctx->leaderId]->write_socket_fd, joinPacket, ctx->packetHeaderSize + strlen("JOIN"))) < 0) {
    debug("sendAll: Failed. numBytesSent: %d\n", numBytesSent);
    return -1;
  }

  if (ctx->crashDelay != 0) {
    debug("============================================\n");
    debug("Starting thread to crash.\n");
    pthread_t crashThread;
    pthread_create(&crashThread, NULL, crash, NULL);
    pthread_detach(crashThread);
    debug("Successfully started thread to crash.\n");
    debug("============================================\n\n\n\n");
  }

  if (numBytesSent == 0) {
    debug("Nothing was sent (JOIN). numBytesSent is 0!!\n");
  } else if (numBytesSent < ctx->packetHeaderSize + strlen("JOIN")) {
    debug("Partial join request was sent!!\n");
  } else {
    debug("Requested to join successfully (sent %d bytes).\n", numBytesSent);
  }

  char* newView = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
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

  char* viewIdStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (viewIdStr == NULL) {
    debug("joinGroup: view id string is NULL\n");
    return -1;
  }
  int viewId = atoi(viewIdStr);

  char* memberListStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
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

  ctx->viewId = viewId;

  info("{peer_id:%d, view_id: %d, leader: %d, memb_list: [%s]}\n",
    ctx->processId,
    ctx->viewId,
    ctx->leaderId + 1,
    toPrintableString(ctx->view)
  );

  return joined;
}

void* listenForViewChanges() {
  fd_set masterFdSet;

  struct timeval timeout;
  timeout.tv_sec = 1;
  timeout.tv_usec = 0;

  while (ctx->leaderId != ctx->processId) {
    FD_ZERO(&masterFdSet);
    FD_SET(ctx->peers[ctx->leaderId]->read_socket_fd, &masterFdSet);
    int result = select(ctx->peers[ctx->leaderId]->read_socket_fd + 1, &masterFdSet, NULL, NULL, &timeout);
    if (result == -1) {
      perror("select");
      exit(4);
    } else if (result == 0) {
      continue;
    }

    if (ctx->leaderId == ctx->processId) break;

    char* message = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);

    if (strcmp(message, "REQ") == 0) {
      handleReq();
    } else if (strcmp(message, "NEWVIEW") == 0) {
      handleNewViewAsMember();
    } else if (strcmp(message, "NEWLEADER") == 0) {
      handleNewLeader();
    } else {
      info("listenForViewChanges: Received unknown message \"%s\" from leader\n", message);
    }

    free(message);
  }

  return NULL;
}

void* handleReq() {
  char* operationType = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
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
  char* reqIdStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (reqIdStr == NULL) {
    debug("handleAdd: view id string is NULL\n");
    return NULL;
  }
  int reqId = atoi(reqIdStr);

  char* viewIdStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (viewIdStr == NULL) {
    debug("handleAdd: view id string is NULL\n");
    return NULL;
  }
  int viewId = atoi(viewIdStr);

  char* peerIdStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (peerIdStr == NULL) {
    debug("handleAdd: view id string is NULL\n");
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

  debug("handleAdd: Successfully created pending membership obj with view id: %d, peer id: %d, request id: %d, operation type: %s\n",
    pendingMembership->viewId,
    pendingMembership->peerId + 1,
    pendingMembership->reqId,
    pendingMembership->operationType
  );

  debug("handleAdd: Sending OK to leader %d\n", ctx->leaderId + 1);
  sendOk();
  debug("handleAdd: Successfully sent OK to leader %d\n", ctx->leaderId + 1);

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
  if ((numBytesSent = sendAll(ctx->peers[ctx->leaderId]->write_socket_fd, okPacket, ctx->packetHeaderSize + strlen("OK"))) < 0) {
    debug("sendOk :sendAll: Failed to send ok packet. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  if ((numBytesSent = sendAll(ctx->peers[ctx->leaderId]->write_socket_fd, reqIdPacket, strlen(reqIdPacket))) < 0) {
    debug("sendOk :sendAll: Failed to send reqId packet. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  if ((numBytesSent = sendAll(ctx->peers[ctx->leaderId]->write_socket_fd, viewIdPacket, strlen(viewIdPacket))) < 0) {
    debug("sendOk :sendAll: Failed to send view id packet. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  return NULL;
}

void* handleDel() {
  char* reqIdStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (reqIdStr == NULL) {
    debug("handleDel: view id string is NULL\n");
    return NULL;
  }
  int reqId = atoi(reqIdStr);

  char* viewIdStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (viewIdStr == NULL) {
    debug("handleDel: view id string is NULL\n");
    return NULL;
  }
  int viewId = atoi(viewIdStr);

  char* peerIdStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (peerIdStr == NULL) {
    debug("handleDel: view id string is NULL\n");
    return NULL;
  }
  int peerId = atoi(peerIdStr);

  if (pendingMembership != NULL) {
    debug("handleDel: There is another REQ (id: %d) pending (%s)!\n", pendingMembership->reqId, pendingMembership->operationType);
    exit(1);
  }

  pendingMembership = malloc(sizeof(struct PendingMembership));
  pendingMembership->operationType= "DEL";
  pendingMembership->reqId = reqId;
  pendingMembership->viewId = viewId;
  pendingMembership->peerId = peerId;

  debug("handleDel: Successfully created pending membership obj with view id: %d, peer id: %d, request id: %d, operation type: %s\n",
    pendingMembership->viewId,
    pendingMembership->peerId + 1,
    pendingMembership->reqId,
    pendingMembership->operationType
  );

  debug("handleDel: Sending OK to leader %d\n", ctx->leaderId + 1);
  sendOk();
  debug("handleDel: Successfully sent OK to leader %d\n", ctx->leaderId + 1);

  return NULL;
}

int handleNewViewAsMember() {
  char* viewIdStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (viewIdStr == NULL) {
    debug("handleNewViewAsMember: view id string is NULL\n");
    return -1;
  }
  int viewId = atoi(viewIdStr);

  char* memberListStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (memberListStr == NULL) {
    debug("handleNewViewAsMember: member lsit string is NULL\n");
    return -1;
  }

  debug("handleNewViewAsMember: received view id: %d\n", viewId);
  debug("handleNewViewAsMember: received member string: %s\n", memberListStr);

  int numMembers = 0;
  int* memberList = parseCSVIntToArray(memberListStr, &numMembers);

  debug("handleNewViewAsMember: parsed member string, num members: %d\n", numMembers);

  ctx->viewId = viewId;
  ctx->view = NULL;

  int joined = 0;
  for (int i = 0; i < numMembers; i++) {
    if (memberList[i] == ctx->processId) {
      joined = 1;
    }

    appendMember(&(ctx->view), ctx->peers[memberList[i]]);
  }

  info("{peer_id:%d, view_id: %d, leader: %d, memb_list: [%s]}\n",
    pendingMembership->peerId,
    ctx->viewId,
    ctx->leaderId + 1,
    toPrintableString(ctx->view)
  );

  free(pendingMembership);
  pendingMembership = NULL;

  return joined;
}

void* handleNewLeader() {
  char* reqIdStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (reqIdStr == NULL) {
    debug("handleAdd: req id string is NULL\n");
    return NULL;
  }
  int reqId = atoi(reqIdStr);

  char* viewIdStr = receivePacket(ctx->peers[ctx->leaderId]->read_socket_fd);
  if (viewIdStr == NULL) {
    debug("handleAdd: view id string is NULL\n");
    return NULL;
  }
  int viewId = atoi(viewIdStr);

  if (ctx->viewId != viewId) {
    info("handleNewLeader: New leader in a different (%d) view. Mine: %d\n", viewId, ctx->viewId);
    exit(1);
  }

  if (pendingMembership == NULL) {
    sendNothing();
    info("handleNewLeader: sent nothing to leader\n");
    return NULL;
  }

  sendPendingMembership();

  return NULL;
}

void* sendNothing() {
  char* nothingPacket = createPacket("NOTHING");
  if (nothingPacket == NULL) {
    info("sendNothing: nothingPacket is NULL\n");
    return NULL;
  }

  int numBytesSent;
  if ((numBytesSent = sendAll(ctx->peers[ctx->leaderId]->write_socket_fd, nothingPacket, ctx->packetHeaderSize + strlen("NOTHING"))) < 0) {
    info("sendNothing :sendAll: Failed to send nothing packet. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  return NULL;
}

void* sendPendingMembership() {
  char* operationTypePacket = createPacket(pendingMembership->operationType);
  if (operationTypePacket == NULL) {
    debug("sendPendingMembership: Failed to create operation type packet");
    return NULL;
  }

  char reqIdStr[32];
  snprintf(reqIdStr, 32, "%d", pendingMembership->reqId);
  char* reqIdPacket = createPacket(reqIdStr);
  if (reqIdPacket == NULL) {
    debug("sendPendingMembership: Failed to create request id packet");
    return NULL;
  }

  char viewIdStr[32];
  snprintf(viewIdStr, 32, "%d", pendingMembership->viewId);
  char* viewIdPacket = createPacket(viewIdStr);
  if (viewIdPacket == NULL) {
    debug("sendPendingMembership: Failed to create view id packet");
    return NULL;
  }

  char peedIdStr[32];
  snprintf(peedIdStr, 32, "%d", pendingMembership->peerId);
  char* peerIdPacket = createPacket(peedIdStr);
  if (peerIdPacket == NULL) {
    debug("sendPendingMembership: Failed to create peer id packet");
    return NULL;
  }

  int numBytesSent;
  if ((numBytesSent = sendAll(ctx->peers[ctx->leaderId]->write_socket_fd, operationTypePacket, strlen(operationTypePacket))) < 0) {
    debug("sendPendingMembership: sendAll: Failed to send operationTypePacket to leader. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  if ((numBytesSent = sendAll(ctx->peers[ctx->leaderId]->write_socket_fd, reqIdPacket, strlen(reqIdPacket))) < 0) {
    debug("sendPendingMembership: sendAll: Failed to send reqIdPacket to leader. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  if ((numBytesSent = sendAll(ctx->peers[ctx->leaderId]->write_socket_fd, viewIdPacket, strlen(viewIdPacket))) < 0) {
    debug("sendPendingMembership: sendAll: Failed to send viewIdPacket to leader. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  if ((numBytesSent = sendAll(ctx->peers[ctx->leaderId]->write_socket_fd, peerIdPacket, strlen(peerIdPacket))) < 0) {
    debug("sendPendingMembership: sendAll: Failed to send peerIdPacket to leader. numBytesSent: %d\n", numBytesSent);
    return NULL;
  }

  return NULL;
}

void* crash(void* input) {
  sleep(ctx->crashDelay);
  info("{peer_id:%d, view_id: %d, leader: %d, message:\"crashing\"}\n", ctx->processId + 1, ctx->viewId, ctx->leaderId + 1);
  ctx->alive = 0;

  return NULL;
}
