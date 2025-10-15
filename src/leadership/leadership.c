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

struct PendingRequest {
  char* operationType;
  int viewId;
  int peerId;
  int reqId;
};

void* handleJoin(int);
void* handleOk(int);
void* handleNewView();
void* prepareFdSet(fd_set*, int*);
void* handleNewLeaderResponse(Peer* peer, struct PendingRequest** pendingRequests, int* pendingRequestsCount);
void* sendNewLeader();
void* takeOverLeadership();
void* crashLeader();

struct PendingLeadership* pendingLeadership = NULL;
int requests = 0;

void* handleLeadership(void* input) {
  if (ctx->takeOverLeadership) {
    takeOverLeadership();
  } else {
    debug("============================================\n");
    debug("Adding myself to view\n");
    appendMember(&(ctx->view), ctx->peers[ctx->processId]);
    ctx->viewId += 1;
    info("{peer_id:%d, view_id: %d, leader: %d, memb_list: [%s]}\n",
      ctx->processId + 1,
      ctx->viewId,
      ctx->leaderId + 1,
      toPrintableString(ctx->view)
    );
    debug("Successfully added myself to the view\n");
    debug("============================================\n\n\n\n");
  }

  fd_set masterFdSet;
  int fdMax = -1;

  while (1) {
    debug("============================================\n");
    debug("Preparing FD SET\n");
    prepareFdSet(&masterFdSet, &fdMax);
    debug("Successfully prepared FD SET\n");
    debug("============================================\n\n\n\n");

    debug("============================================\n");
    debug("Started polling\n");
    if (select(fdMax + 1, &masterFdSet, NULL, NULL, NULL) == -1) {
      perror("select");
      exit(EXIT_FAILURE);
    }
    debug("Finished polling\n");
    debug("============================================\n\n\n\n");

    for (int i = 0; i < ctx->numPeers; i++) {
      if (i == ctx->processId) continue;
      if (ctx->peers[i]->alive == 0) continue;
      if (FD_ISSET(ctx->peers[i]->read_socket_fd, &masterFdSet) != 1) continue;

      char buf[1];
      int n = recv(ctx->peers[i]->read_socket_fd, buf, sizeof(buf), MSG_PEEK);
      if (n == 0) {
        debug("handleLeadership: peer %d closed the connection\n", i + 1);
        continue;
      } else if (n < 0) {
        debug("handleLeadership: Failed to MSG_PEEK peer %d read socket\n", ctx->peers[i]->id + 1);
        perror("recv");
        exit(1);
      }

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

  char* operationTypePacket = createPacket("ADD");
  if (operationTypePacket == NULL) {
    debug("handleJoin: Failed to create operation type packet");
    return NULL;
  }

  char reqIdStr[32];
  snprintf(reqIdStr, 32, "%d", pendingLeadership->reqId);
  char* reqIdPacket = createPacket(reqIdStr);
  if (reqIdPacket == NULL) {
    debug("handleJoin: Failed to create request id packet");
    return NULL;
  }

  char viewIdStr[32];
  snprintf(viewIdStr, 32, "%d", pendingLeadership->viewId);
  char* viewIdPacket = createPacket(viewIdStr);
  if (viewIdPacket == NULL) {
    debug("handleJoin: Failed to create view id packet");
    return NULL;
  }

  char peedIdStr[32];
  snprintf(peedIdStr, 32, "%d", pendingLeadership->peerId);
  char* peerIdPacket = createPacket(peedIdStr);
  if (peerIdPacket == NULL) {
    debug("handleJoin: Failed to create peer id packet");
    return NULL;
  }

  debug("handleJoin: Successfully created REQ details packet\n");

  char* reqPacket = createPacket("REQ");
  int sentCount = 0;
  for (Member* cur = ctx->view; cur != NULL; cur = cur->next) {
    if (cur->member->id == ctx->processId) continue;

    int numBytesSent;
    if ((numBytesSent = sendAll(cur->member->write_socket_fd, reqPacket, ctx->packetHeaderSize + strlen("REQ"))) < 0) {
      debug("handleJoin: sendAll: Failed to send reqPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, operationTypePacket, ctx->packetHeaderSize + strlen("ADD"))) < 0) {
      debug("handleJoin: sendAll: Failed to send operationTypePacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, reqIdPacket, strlen(reqIdPacket))) < 0) {
      debug("handleJoin: sendAll: Failed to send reqIdPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, viewIdPacket, strlen(viewIdPacket))) < 0) {
      debug("handleJoin: sendAll: Failed to send viewIdPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, peerIdPacket, strlen(peerIdPacket))) < 0) {
      debug("handleJoin: sendAll: Failed to send peerIdPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
      return NULL;
    }

    sentCount += 1;
  }

  debug("handleJoin: sent REQ to %d nodes in current view\n", sentCount);

  if (countMembers(ctx->view) - 1 == 0) {
    handleNewView();
  } // Else wait for OKs

  return NULL;
}

void* handleOk(int peerId) {
  char* reqIdStr = receivePacket(ctx->peers[peerId]->read_socket_fd);
  int requestId = atoi(reqIdStr);

  char* viewIdStr = receivePacket(ctx->peers[peerId]->read_socket_fd);
  int viewId = atoi(viewIdStr);

  if (requestId != pendingLeadership->reqId) {
    debug("handleOk: received OK from peer %d for request id %d, but pending request id was %d!\n", peerId + 1, requestId, pendingLeadership->reqId);
    return NULL;
  }

  if ((strcmp(pendingLeadership->operationType, "ADD") == 0 && viewId != pendingLeadership->viewId)
  || (strcmp(pendingLeadership->operationType, "DEL") == 0 && viewId != ctx->viewId)
  ) {
    debug("handleOk: received OK from peer %d for view id %d, but pending view id was %d!\n", peerId + 1, viewId, pendingLeadership->viewId);
    return NULL;
  }

  pendingLeadership->okCount += 1;
  debug("handleOk: received OK from peer %d for request id %d\n", peerId + 1, pendingLeadership->reqId);

  if (strcmp(pendingLeadership->operationType, "ADD") == 0) {
    if (pendingLeadership->okCount == countMembers(ctx->view) - 1) {
      debug("handleOk: Received OK from all other members, sending NEWVIEW\n");
      handleNewView();
    }
  } else if (strcmp(pendingLeadership->operationType, "DEL") == 0) {
    if (pendingLeadership->okCount == countMembers(ctx->view) - 2) {
      debug("handleOk: Received OK from all other members, sending NEWVIEW\n");
      handleNewView();
    }
  }

  return NULL;
}

void* handleSeparation(int peerId) {
  if (pendingLeadership != NULL) {
    debug("handleJoin: received DEL request while another one is pending (request id: %d)\n", pendingLeadership->reqId);
    return NULL;
  }

  requests += 1;

  debug("handleSeparation: creating pending leadership obj\n");

  pendingLeadership = malloc(sizeof(struct PendingLeadership));

  pendingLeadership->operationType = "DEL"; // This has the null terminator
  pendingLeadership->reqId = requests;
  pendingLeadership->viewId = ctx->viewId + 1;
  pendingLeadership->peerId = peerId;
  pendingLeadership->okCount = 0;

  debug("handleSeparation: Successfully created pending leadership obj with view id: %d, peer id: %d, request id: %d, operation type: %s\n",
    pendingLeadership->viewId,
    pendingLeadership->peerId + 1,
    pendingLeadership->reqId,
    pendingLeadership->operationType
  );

  debug("handleSeparation: Creating REQ details");

  char* operationTypePacket = createPacket("DEL");
  if (operationTypePacket == NULL) {
    debug("handleNewView: Failed to create operation type packet");
    return NULL;
  }

  char reqIdStr[32];
  snprintf(reqIdStr, 32, "%d", pendingLeadership->reqId);
  char* reqIdPacket = createPacket(reqIdStr);
  if (reqIdPacket == NULL) {
    debug("handleSeparation: Failed to create request id packet");
    return NULL;
  }

  char viewIdStr[32];
  snprintf(viewIdStr, 32, "%d", ctx->viewId);
  char* viewIdPacket = createPacket(viewIdStr);
  if (viewIdPacket == NULL) {
    debug("handleSeparation: Failed to create view id packet");
    return NULL;
  }

  char peedIdStr[32];
  snprintf(peedIdStr, 32, "%d", pendingLeadership->peerId);
  char* peerIdPacket = createPacket(peedIdStr);
  if (peerIdPacket == NULL) {
    debug("handleSeparation: Failed to create peer id packet");
    return NULL;
  }

  debug("handleSeparation: Successfully created REQ details packet\n");

  char* reqPacket = createPacket("REQ");
  int sentCount = 0;
  for (Member* cur = ctx->view; cur != NULL; cur = cur->next) {
    if (cur->member->id == ctx->processId) continue;
    if (cur->member->id == pendingLeadership->peerId) continue;

    int numBytesSent;
    if ((numBytesSent = sendAll(cur->member->write_socket_fd, reqPacket, ctx->packetHeaderSize + strlen("REQ"))) < 0) {
      debug("handleJoin: sendAll: Failed to send reqPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, operationTypePacket, ctx->packetHeaderSize + strlen("DEL"))) < 0) {
      debug("handleJoin: sendAll: Failed to send operationTypePacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, reqIdPacket, strlen(reqIdPacket))) < 0) {
      debug("handleJoin: sendAll: Failed to send reqIdPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, viewIdPacket, strlen(viewIdPacket))) < 0) {
      debug("handleJoin: sendAll: Failed to send viewIdPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, peerIdPacket, strlen(peerIdPacket))) < 0) {
      debug("handleJoin: sendAll: Failed to send peerIdPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
      return NULL;
    }

    sentCount += 1;
  }

  debug("handleJoin: sent REQ to %d nodes in current view\n", sentCount);

  if (countMembers(ctx->view) - 1 == 1) {
    handleNewView();
  } // Else wait for OKs

  return NULL;
}

void* handleNewView() {
  debug("handleNewView: Updating view with peer %d\n", pendingLeadership->peerId + 1);

  if (strcmp(pendingLeadership->operationType, "ADD") == 0) {
    appendMember(&ctx->view, ctx->peers[pendingLeadership->peerId]);
    ctx->viewId = pendingLeadership->viewId;
    info("{peer_id:%d, view_id: %d, leader: %d, memb_list: [%s]}\n",
      pendingLeadership->peerId,
      pendingLeadership->viewId,
      ctx->leaderId + 1,
      toPrintableString(ctx->view)
    );
    debug("handleNewView: Successfully added peer %d to view\n", pendingLeadership->peerId + 1);
    debug("handleNewView: New view: [%s]\n", toPrintableString(ctx->view));
  } else if (strcmp(pendingLeadership->operationType, "DEL") == 0) {
    deleteMember(&ctx->view, pendingLeadership->peerId);
    ctx->viewId = pendingLeadership->viewId;
    info("{peer_id:%d, view_id: %d, leader: %d, memb_list: [%s]}\n",
      pendingLeadership->peerId,
      pendingLeadership->viewId,
      ctx->leaderId + 1,
      toPrintableString(ctx->view)
    );
    debug("handleNewView: Successfully deleted peer %d from view\n", pendingLeadership->peerId + 1);
    debug("handleNewView: New view: [%s]\n", toPrintableString(ctx->view));
  }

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

  if (ctx->leaderCrash == 1 && countMembers(ctx->view) == ctx->numPeers) {
    crashLeader();
  }

  return NULL;
}

void* prepareFdSet(fd_set* fdSet, int* fdMax) {
  FD_ZERO(fdSet);

  for (int i = 0; i < ctx->numPeers; i++) {
    if (i == ctx->processId) continue;
    if (ctx->peers[i]->alive != 1) continue;

    FD_SET(ctx->peers[i]->read_socket_fd, fdSet);

    if (ctx->peers[i]->read_socket_fd > *fdMax) {
      *fdMax = ctx->peers[i]->read_socket_fd;
    }
  }

  return NULL;
}

void* takeOverLeadership() {
  debug("takeOverLeadership: Started\n");

  ctx->takeOverLeadership = 0;

  if (pendingLeadership != NULL) {
    info("takeOverLeadership: There is a pending leadership operation\n");
    exit(1);
  }

  deleteMember(&ctx->view, ctx->leaderId - 1);
  debug("takeOverLeadership: Removed old leader from view\n");

  debug("takeOverLeadership: sending new leader\n");
  sendNewLeader();
  debug("takeOverLeadership: sent new leader\n");

  fd_set fdSet;
  int fdMax = -1;
  FD_ZERO(&fdSet);

  int remainingPeersCount = 0;
  for (Member* cur = ctx->view; cur != NULL; cur = cur->next) {
    if (cur->member->id == ctx->leaderId - 1) continue;
    if (cur->member->id == ctx->processId) continue;

    remainingPeersCount += 1;
  }

  debug("takeOverLeadership: Remaing peers count: %d\n", remainingPeersCount);

  struct PendingRequest** pendingRequests = malloc(sizeof(struct PendingRequest*) * remainingPeersCount);
  int pendingRequestsCount = 0;
  for (Member* cur = ctx->view; cur != NULL; cur = cur->next) {
    if (cur->member->id == ctx->leaderId - 1) continue;
    if (cur->member->id == ctx->processId) continue;

    debug("takeOverLeadership: Handling new leader response from peer %d\n", cur->member->id + 1);
    handleNewLeaderResponse(cur->member, pendingRequests, &pendingRequestsCount);
    debug("takeOverLeadership: Succesfully handled new leader response from peer %d\n", cur->member->id + 1);
  }

  debug("takeOverLeadership: Pending requests count: %d\n", pendingRequestsCount);

  if (pendingRequestsCount == 0) {
    return NULL;
  }

  for (int i = 1; i < pendingRequestsCount; i++) {
    if (pendingRequests[i]->reqId != pendingRequests[0]->reqId) {
      info("takeOverLeadership: Multiple pending requests found!\n");
      exit(1);
    }
  }

  if (strcmp(pendingRequests[0]->operationType, "ADD") == 0) {
    appendMember(&ctx->view, ctx->peers[pendingRequests[0]->peerId]);
  } else if (strcmp(pendingRequests[0]->operationType, "DEL") == 0) {
    deleteMember(&ctx->view, pendingRequests[0]->peerId);
  } else {
    info("takeOverLeadership: unknown operation type found\n");
    exit(1);
  }

  pendingLeadership = malloc(sizeof(struct PendingLeadership));

  pendingLeadership->operationType = strdup(pendingRequests[0]->operationType);
  pendingLeadership->reqId = pendingRequests[0]->reqId;
  pendingLeadership->viewId = ctx->viewId + 1;
  pendingLeadership->peerId = pendingRequests[0]->peerId;
  pendingLeadership->okCount = 0;

  debug("takeOverLeadership: Successfully created pending leadership obj with view id: %d, peer id: %d, request id: %d, operation type: %s\n",
    pendingLeadership->viewId,
    pendingLeadership->peerId + 1,
    pendingLeadership->reqId,
    pendingLeadership->operationType
  );


  debug("takeOverLeadership: Handling new view\n");
  handleNewView();
  debug("takeOverLeadership: Successfully handled new view\n");

  debug("takeOverLeadership: Successful\n");
  return NULL;
}

void* sendNewLeader() {
  char* newLeaderPacket = createPacket("NEWLEADER");

  char reqIdStr[32];
  snprintf(reqIdStr, 32, "%d", ++requests);
  char* reqIdPacket = createPacket(reqIdStr);
  if (reqIdPacket == NULL) {
    debug("sendNewLeader: Failed to create request id packet");
    return NULL;
  }

  char viewIdStr[32];
  snprintf(viewIdStr, 32, "%d", ctx->viewId);
  char* viewIdPacket = createPacket(viewIdStr);
  if (viewIdPacket == NULL) {
    debug("sendNewLeader: Failed to create view id packet");
    return NULL;
  }

  for (Member* cur = ctx->view; cur != NULL; cur = cur->next) {
    if (cur->member->id == ctx->leaderId - 1) continue;
    if (cur->member->id == ctx->processId) continue;

    int numBytesSent;
    if ((numBytesSent = sendAll(cur->member->write_socket_fd, newLeaderPacket, ctx->packetHeaderSize + strlen("NEWLEADER"))) < 0) {
      info("sendNewLeader: sendAll: Failed to send newLeaderPacket. numBytesSent: %d\n", numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, reqIdPacket, strlen(reqIdPacket))) < 0) {
      info("sendNewLeader: sendAll: Failed to send reqIdPacket. numBytesSent: %d\n", numBytesSent);
      return NULL;
    }

    if ((numBytesSent = sendAll(cur->member->write_socket_fd, viewIdPacket, strlen(viewIdPacket))) < 0) {
      info("sendNewLeader: sendAll: Failed to send viewIdPacket. numBytesSent: %d\n", numBytesSent);
      return NULL;
    }
  }

  return NULL;
}

void* handleNewLeaderResponse(Peer* peer, struct PendingRequest** pendingRequests, int* pendingRequestsCount) {
  char* operationType = receivePacket(peer->read_socket_fd);
  if (operationType == NULL) {
    info("handleNewLeaderResponse: NULL operation type\n");
    return NULL;
  }

  if (strcmp(operationType, "NOTHING") == 0) {
    return NULL;
  }

  *pendingRequestsCount += 1;

  char* reqIdStr = receivePacket(peer->read_socket_fd);
  if (reqIdStr == NULL) {
    info("handleNewLeaderResponse: view id string is NULL\n");
    return NULL;
  }
  int reqId = atoi(reqIdStr);

  char* viewIdStr = receivePacket(peer->read_socket_fd);
  if (viewIdStr == NULL) {
    info("handleNewLeaderResponse: view id string is NULL\n");
    return NULL;
  }
  int viewId = atoi(viewIdStr);

  char* peerIdStr = receivePacket(peer->read_socket_fd);
  if (peerIdStr == NULL) {
    info("handleNewLeaderResponse: view id string is NULL\n");
    return NULL;
  }
  int peerId = atoi(peerIdStr);

  pendingRequests[*pendingRequestsCount - 1] = malloc(sizeof(struct PendingRequest));
  pendingRequests[*pendingRequestsCount - 1]->operationType = strdup(operationType);
  pendingRequests[*pendingRequestsCount - 1]->reqId = reqId;
  pendingRequests[*pendingRequestsCount - 1]->viewId = viewId;
  pendingRequests[*pendingRequestsCount - 1]->peerId = peerId;

  return NULL;
}

void* crashLeader() {
  if (ctx->crashLeaderWithNothing == 0) {
    if (pendingLeadership != NULL) {
      info("crashLeader: received DEL request while another one is pending (request id: %d)\n", pendingLeadership->reqId);
      exit(1);
    }

    requests += 1;

    debug("crashLeader: creating pending leadership obj\n");

    pendingLeadership = malloc(sizeof(struct PendingLeadership));

    pendingLeadership->operationType = "DEL"; // This has the null terminator
    pendingLeadership->reqId = requests;
    pendingLeadership->viewId = ctx->viewId + 1;
    pendingLeadership->peerId = ctx->peers[ctx->numPeers - 1]->id; // Try to del the last peer
    pendingLeadership->okCount = 0;

    debug("crashLeader: Successfully created pending leadership obj with view id: %d, peer id: %d, request id: %d, operation type: %s\n",
      pendingLeadership->viewId,
      pendingLeadership->peerId + 1,
      pendingLeadership->reqId,
      pendingLeadership->operationType
    );

    debug("crashLeader: Creating REQ details");

    char* operationTypePacket = createPacket("DEL");
    if (operationTypePacket == NULL) {
      debug("crashLeader: Failed to create operation type packet");
      return NULL;
    }

    char reqIdStr[32];
    snprintf(reqIdStr, 32, "%d", pendingLeadership->reqId);
    char* reqIdPacket = createPacket(reqIdStr);
    if (reqIdPacket == NULL) {
      debug("crashLeader: Failed to create request id packet");
      return NULL;
    }

    char viewIdStr[32];
    snprintf(viewIdStr, 32, "%d", ctx->viewId);
    char* viewIdPacket = createPacket(viewIdStr);
    if (viewIdPacket == NULL) {
      debug("crashLeader: Failed to create view id packet");
      return NULL;
    }

    char peedIdStr[32];
    snprintf(peedIdStr, 32, "%d", pendingLeadership->peerId);
    char* peerIdPacket = createPacket(peedIdStr);
    if (peerIdPacket == NULL) {
      debug("crashLeader: Failed to create peer id packet");
      return NULL;
    }

    debug("crashLeader: Successfully created REQ details packet\n");

    char* reqPacket = createPacket("REQ");
    int sentCount = 0;
    for (Member* cur = ctx->view; cur != NULL; cur = cur->next) {
      if (cur->member->id == ctx->processId) continue;
      if (cur->member->id == ctx->leaderId + 1) continue; // Do not send it to the next leader.
      if (cur->member->id == pendingLeadership->peerId) continue;

      int numBytesSent;
      if ((numBytesSent = sendAll(cur->member->write_socket_fd, reqPacket, ctx->packetHeaderSize + strlen("REQ"))) < 0) {
        debug("crashLeader: sendAll: Failed to send reqPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
        return NULL;
      }

      if ((numBytesSent = sendAll(cur->member->write_socket_fd, operationTypePacket, ctx->packetHeaderSize + strlen("DEL"))) < 0) {
        debug("crashLeader: sendAll: Failed to send operationTypePacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
        return NULL;
      }

      if ((numBytesSent = sendAll(cur->member->write_socket_fd, reqIdPacket, strlen(reqIdPacket))) < 0) {
        debug("crashLeader: sendAll: Failed to send reqIdPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
        return NULL;
      }

      if ((numBytesSent = sendAll(cur->member->write_socket_fd, viewIdPacket, strlen(viewIdPacket))) < 0) {
        debug("crashLeader: sendAll: Failed to send viewIdPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
        return NULL;
      }

      if ((numBytesSent = sendAll(cur->member->write_socket_fd, peerIdPacket, strlen(peerIdPacket))) < 0) {
        debug("crashLeader: sendAll: Failed to send peerIdPacket to peer %d. numBytesSent: %d\n", cur->member->id + 1, numBytesSent);
        return NULL;
      }

      sentCount += 1;
    }

    debug("crashLeader: sent DEL REQ to all members except next leader, sent count: %d\n", sentCount);
  }

  info("{peer_id:%d, view_id: %d, leader: %d, message:\"crashing\"}\n", ctx->processId + 1, ctx->viewId, ctx->leaderId + 1);
  ctx->alive = 0;

  return NULL;
}
