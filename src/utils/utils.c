#include "utils.h"

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include <getopt.h>

#include <netdb.h>
#include <sys/types.h>
#include <sys/socket.h>

#include "../config/config.h"
#include "../peers/peers.h"
#include "../logger/logger.h"

char* getNameInfo(struct sockaddr* peerAddr, socklen_t* peerAddrLen) {
  char* peerName = malloc(NI_MAXHOST);
  if (!peerName) {
    perror("malloc");
    exit(EXIT_FAILURE);
  }

  if (getnameinfo(peerAddr, *peerAddrLen, peerName, ctx->maxPeerNameSize, NULL, 0, NI_NAMEREQD) < 0) {
    perror("getnameinfo");
    exit(EXIT_FAILURE);
  }

  // Reduce FQDN by trimming at the first dot
  char *dot = strchr(peerName, '.');
  if (dot) {
    *dot = '\0';
  }

  return peerName;
}

int bindToBest(struct addrinfo* addr_info) {
  int yes = 1;

  int socketFd;

  for (struct addrinfo* p = addr_info; p != NULL; p = p->ai_next) {
    if ((socketFd = socket(p->ai_family, p->ai_socktype, p->ai_protocol)) < 0) {
      perror("socket");
      continue;
    }

    if (setsockopt(socketFd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(int)) < 0) {
      perror("setsockopt");
      exit(EXIT_FAILURE);
    }

    if (bind(socketFd, p->ai_addr, p->ai_addrlen) < 0) {
      close(socketFd);
      perror("bind");
      continue;
    }

    char host[NI_MAXHOST];
    char service[NI_MAXSERV];
    getnameinfo(addr_info->ai_addr, addr_info->ai_addrlen, host, sizeof(host), service, sizeof(service), 0);
    debug("Successfully bound to %s Service: %s\n", host, service);

    return socketFd;
  }

  return -1;
}

void* acceptConnections(void* input) {
  while (ctx->inboundConnections < ctx->numPeers - 1) {
    int peerFd;
    struct sockaddr_storage peerAddr;
    socklen_t peerAddrLen = sizeof(peerAddr);

    if ((peerFd = accept(ctx->socketFd, (struct sockaddr*)&peerAddr, &peerAddrLen)) < 0) {
      perror("accept");
      exit(EXIT_FAILURE);
    }

    char* peerName = getNameInfo((struct sockaddr*)&peerAddr, &peerAddrLen);

    int found = 0;
    for (int i = 0; i < ctx->numPeers && found == 0; i++) {
      if (strcmp(ctx->peers[i]->name, peerName) == 0) {
        found = 1;

        ctx->peers[i]->read_socket_fd = peerFd;

        ctx->peers[i]->read_addr_info = malloc(peerAddrLen);
        memcpy(ctx->peers[i]->read_addr_info, &peerAddr, peerAddrLen);

        ctx->peers[i]->read_addr_info_len = peerAddrLen;

        break;
      }
    }

    if (found == 0) {
      info("Received connection from an unknown peer %s\n", peerName);
    } else {
      debug("Successful inbound connection from %s\n", peerName);
    }

    free(peerName);

    ctx->inboundConnections += 1;
  }

  return NULL;
}

char* createPacket(char* content) {
  int contentSize = strlen(content);

  if (contentSize <= 0) {
    debug("createPacket: invalid content, inferred size was zero\n");
    return NULL;
  }

  if (contentSize > ctx->maxPacketSize) {
    debug("Content too large for packet\n");
    return NULL;
  }

  int totalSize = ctx->packetHeaderSize + contentSize;
  char* packet = malloc(totalSize + 1);
  if (packet == NULL) {
    perror("malloc");
    return NULL;
  }

  // Format header as zero-padded ASCII number of fixed width
  // e.g., if ctx->packetHeaderSize = 8, "00000042"
  snprintf(packet, ctx->packetHeaderSize + 1, "%0*d", ctx->packetHeaderSize, contentSize);

  memcpy(packet + ctx->packetHeaderSize, content, contentSize);

  packet[totalSize] = '\0';

  return packet;
}

int sendAll(int socketFd, char* buf, int len) {
  int total = 0;

  int n, bytesleft = len;
  while(total < len) {
    n = send(socketFd, buf + total, bytesleft, 0);
    if (n == -1) {
      perror("send");
      break;
    };

    total += n;
    bytesleft -= n;
  }

  if (n == -1) {
    return -1;
  }

  return total;
}

char* receivePacket(int socketFd) {
  char* header = malloc(ctx->packetHeaderSize + 1);
  if (header == NULL) {
    perror("malloc");
    return NULL;
  }

  if (receiveAll(socketFd, header, ctx->packetHeaderSize) < 0) {
    perror("receiveAll");
    free(header);
    return NULL;
  }

  header[ctx->packetHeaderSize] = '\0';

  char *endptr;
  long inferredContentSize = strtol(header, &endptr, 10);
  if (*endptr != '\0' || inferredContentSize <= 0 || inferredContentSize > ctx->maxPacketSize) {
    info("Invalid packet size in header: %s\n", header);
    return NULL;
  }

  debug("receivePacket: inferredContentSize: %ld\n", inferredContentSize);

  char* content = malloc(inferredContentSize + 1);
  if (content == NULL) {
    perror("malloc");
    return NULL;
  }

  if (receiveAll(socketFd, content, (int)inferredContentSize) < 0) {
    perror("receiveAll");
    free(content);
    return NULL;
  }

  content[inferredContentSize] = '\0';

  free(header);

  return content;
}

int receiveAll(int socketFd, char* buf, int toBeReceived) {
  for (int received = 0; received != toBeReceived;) {
    int n = recv(socketFd, buf + received, toBeReceived - received, 0);

    if (n < 0) {
      perror("recv");
      return n;
    } else if (n == 0) {
      info("Connection closed while receiving!\n");
      return -1;
    }

    received += n;

    debug("recv got %d bytes, total %d/%d\n", n, received, toBeReceived);
  }

  return toBeReceived;
}

void* parseArgs(int argc, char* const argv[]) {
  int opt;
  int optionIndex = 0;

  static struct option longOptions[] = {
    {"name",     optional_argument, 0,  0 },
    {"network",  optional_argument, 0,  0 },
    {"hostname", optional_argument, 0,  0 },
    {0,          0,                 0,  0 }
  };

  while (1) {
      opt = getopt_long(argc, argv, "h:d:c:t", longOptions, &optionIndex);

      if (opt == -1) break;

      switch (opt) {
          case 0:
              if (strcmp(longOptions[optionIndex].name, "name") == 0) {
                  ctx->name = strdup(optarg);
              } else if (strcmp(longOptions[optionIndex].name, "network") == 0) {
                  ctx->network = strdup(optarg);
              } else if (strcmp(longOptions[optionIndex].name, "hostname") == 0) {
                  ctx->inputHostname = strdup(optarg);
              }
              break;

          case 'h':
              ctx->hostsFilePath = strdup(optarg);
              break;

          case 'd':
              ctx->startDelay = atof(optarg);
              break;

          case 'c':
              ctx->crashDelay = atof(optarg);
              break;

          case 't':
              ctx->leaderCrash = 1;
              break;

          default:
              break;
      }
  }

  debug("parseArgs: name set to %s", ctx->name);
  debug("parseArgs: network set to %s", ctx->network);
  debug("parseArgs: inputHostname set to %s", ctx->inputHostname);
  debug("parseArgs: hostsFilePath set to %s", ctx->hostsFilePath);
  debug("parseArgs: startDelay set to %0.2f", ctx->startDelay);
  debug("parseArgs: crashDelay set to %0.2f", ctx->crashDelay);
  debug("parseArgs: leaderCrash set to %d", ctx->leaderCrash);

  return NULL;
}

void* parseHostsfile() {
  FILE* hostsfile = fopen(ctx->hostsFilePath, "r");
  if (hostsfile == NULL) {
    perror("fopen");
    exit(EXIT_FAILURE);
  }

  ctx->peers = malloc(ctx->maxPeers * sizeof(Peer*));

  char line[ctx->maxPeerNameSize];
  while(fgets(line, ctx->maxPeerNameSize, hostsfile) != NULL) {
    if (ctx->numPeers >= ctx->maxPeers) {
      info("Exeeded maximum number of supported peers.\n");
      fclose(hostsfile);
      exit(1);
    }

    size_t len = strlen(line);
    if (len > 0 && line[len - 1] == '\n') {
      line[len - 1] = '\0';
    }

    if (strcmp(ctx->hostName, line) == 0) {
      ctx->processId = ctx->numPeers;
    }

    Peer* peer = malloc(sizeof(Peer));
    if (!peer) {
      perror("malloc");
      fclose(hostsfile);
      exit(EXIT_FAILURE);
    }

    peer->id = ctx->numPeers;
    peer->name = strdup(line);
    peer->alive = 0;

    ctx->peers[ctx->numPeers] = peer;
    populatePeerInfo(peer);

    ctx->numPeers += 1;
  }

  fclose(hostsfile);

  return NULL;
}

char* joinStrings(char* arr[], int count, char sep) {
  if (count == 0) {
    char* empty = malloc(1);
    if (empty) empty[0] = '\0';
    return empty;
  }

  size_t totalLen = 0;
  for (int i = 0; i < count; i++) {
    totalLen += strlen(arr[i]);
  }
  totalLen += (count - 1);
  totalLen += 1;

  char* result = malloc(totalLen);
  if (!result) return NULL;

  result[0] = '\0';
  for (int i = 0; i < count; i++) {
    strcat(result, arr[i]);
    if (i < count - 1) {
      size_t len = strlen(result);
      result[len] = sep;
      result[len + 1] = '\0';
    }
  }

  return result;
}

char* joinIntegers(int* arr, int count, char sep) {
  if (arr == NULL || count == 0) {
    return NULL;
  }

  int maxDigitsPerInt = 12;
  size_t bufferSize = count * maxDigitsPerInt;
  char* result = malloc(bufferSize);
  if (!result) {
    perror("malloc");
    return NULL;
  }

  result[0] = '\0';

  char temp[32];
  for (int i = 0; i < count; i++) {
    snprintf(temp, sizeof(temp), "%d", arr[i]);
    strcat(result, temp);

    if (i < count - 1) {
      size_t len = strlen(result);
      result[len] = sep;
      result[len + 1] = '\0';
    }
  }

  return result;
}

int* parseCSVIntToArray(const char *input, int *out_count) {
  if (!input || !out_count) return NULL;

  int *array = NULL;
  int count = 0;
  char *token;
  char *input_copy = strdup(input);  // modifiable copy of input
  char *rest = input_copy;

  // First pass: count how many numbers
  while ((token = strtok_r(rest, ",", &rest))) {
    count++;
  }

  free(input_copy);

  // Allocate memory
  array = malloc(count * sizeof(int));
  if (!array) return NULL;  // allocation failed

  // Second pass: actually parse the numbers
  input_copy = strdup(input);
  rest = input_copy;
  int index = 0;

  while ((token = strtok_r(rest, ",", &rest))) {
    array[index++] = atoi(token);
  }

  free(input_copy);
  *out_count = count;
  return array;
}
