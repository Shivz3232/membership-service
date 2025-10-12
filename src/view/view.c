#include "view.h"

#include <stdio.h>
#include <stdlib.h>

#include "../utils/utils.h"

Member* createMember(Peer* peer) {
  Member* newNode = malloc(sizeof(Member));
  if (!newNode) {
    perror("malloc");
    return NULL;
  }

  newNode->member = peer;
  newNode->next = NULL;

  return newNode;
}


void* appendMember(Member** head, Peer* peer) {
  Member* newNode = createMember(peer);
  if (!newNode) return NULL;

  if (*head == NULL) {
    *head = newNode;
    return NULL;
  }

  Member* current = *head;

  while (current->next != NULL) {
    current = current->next;
  }

  current->next = newNode;

  return NULL;
}

void* prependMember(Member** head, Peer* peer) {
  Member* newNode = createMember(peer);
  if (!newNode) return NULL;

  newNode->next = *head;
  *head = newNode;

  return NULL;
}

Member* findMemberById(Member* head, int id) {
  Member* current = head;

  while (current != NULL) {
    if (current->member->id == id) {
      return current;
    }

    current = current->next;
  }

  return NULL; // not found
}

int countMembers(Member* head) {
  int count = 0;

  Member* current = head;
  while (current != NULL) {
    count++;
    current = current->next;
  }

  return count;
}

void* deleteMember(Member** head, int id) {
  Member* current = *head;
  Member* prev = NULL;

  while (current != NULL && current->member->id != id) {
    prev = current;
    current = current->next;
  }

  if (current == NULL) return NULL; // not found

  if (prev == NULL) {
    *head = current->next; // deleting head
  } else {
    prev->next = current->next;
  }

  free(current);

  return NULL;
}

void* freeMembers(Member* head) {
  Member* current = head;
  while (current != NULL) {
    Member* next = current->next;
    free(current);
    current = next;
  }

  return NULL;
}

void* printMembers(Member* head) {
  Member* current = head;
  while (current != NULL) {
    printf("Peer ID: %d, Name: %s\n", current->member->id, current->member->name);
    current = current->next;
  }

  return NULL;
}

char* toTechnicalString(Member* head) {
  int numMembers = countMembers(head);
  int* memberIds = malloc(sizeof(int) * numMembers);

  Member* current = head;
  int i = 0;
  while (current != NULL) {
    memberIds[i] = current->member->id;

    current = current->next;
    i += 1;
  }

  return joinIntegers(memberIds, numMembers, ',');
}

char* toPrintableString(Member* head) {
  int numMembers = countMembers(head);
  int* memberIds = malloc(sizeof(int) * numMembers);

  Member* current = head;
  int i = 0;
  while (current != NULL) {
    memberIds[i] = current->member->id + 1;

    current = current->next;
    i += 1;
  }

  return joinIntegers(memberIds, numMembers, ',');
}
