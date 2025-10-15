#include "../peers/peers.h"
#include "../view/view.h"

#ifndef CONFIG_H
#define CONFIG_H

typedef struct {
  int socketFd;

  int alive;

  int leaderId;
  int takeOverLeadership;
  int crashLeaderWithNothing;
  Member* view;
  int viewId;

  char* name;
  char* network;
  char* inputHostname;
  double startDelay;
  double crashDelay;
  int leaderCrash;

  char* cEnv;
  int processId;
  char* hostName;
  char* port;
  int backlog;
  int channelSize;
  int maxRetries;
  int backoffDuration;

  int heartbeatSocketFd;
  char* heartbeatPort;
  int heartbeatDelay;
  char* heartbeatMessage;

  int numPeers; // NOTE: THIS COUNT INCLUDES SELF
  Peer** peers;
  int inboundConnections;
  int outboundConnections;

  char* hostsFilePath;
  int maxPeers;
  int maxPeerNameSize;

  int packetHeaderSize;
  int maxMessageSize;
  int maxPacketSize;
} Context;

extern Context* ctx;

void* initializeEnvVariables();

#endif
