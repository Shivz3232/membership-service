#include "../peers/peers.h"

#ifndef VIEW_H
#define VIEW_H

typedef struct Member {
  Peer* member;
  struct Member* next;
} Member;

void* appendMember(Member** head, Peer* peer);
void* prependMember(Member** head, Peer* peer);
Member* findMemberById(Member* head, int id);
int countMembers(Member* head);
void* deleteMember(Member** head, int id);
void* freeMembers(Member* head);
void* printMembers(Member* head);
char* toTechnicalString(Member* head);
char* toPrintableString(Member* head);

#endif
