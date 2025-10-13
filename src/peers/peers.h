#include <netdb.h>

#ifndef PEERS_H
#define PEERS_H

typedef struct {
  int id;
  char* name;

  time_t lastSeen;
  int alive;

  int read_socket_fd;
  struct sockaddr_storage* read_addr_info;
  socklen_t read_addr_info_len;

  int write_socket_fd;
  struct addrinfo* write_addr_info;
  struct addrinfo* write_chosen_addr_info;

  int heartbeat_socket_fd;
  struct addrinfo* heartbeat_addr_info;
  struct addrinfo* chosen_heartbeat_addr_info;
} Peer;

void* populatePeerInfo(Peer* peer);
void* dialPeers(void*);
void freePeers(Peer* peers[]);

#endif
