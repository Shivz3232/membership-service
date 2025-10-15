# Membership service.

This implementation serves to simulate the Membership service used in a distributed system.

The membership service provides the following features:
- Joining of a new peer
- Removal of an unhealty peer
- Switching to a new leader in case of leader failure.

This implementation uses heartbeats to detect if a peer has gone unhealthy before initiating the removal flow.

## Limitations

- This version supports only a single operation among the above the 3 at a time, i.e., until one operation is complete another one cannot begin.

# Architecture

Docker is used to model the system of network peers. Note: the Membership Service requires a closed distributed system i.e., all peers are known prior to the system execution.

Node health has been implemented using UDP unicasts. Wherein each node performs multiple unicasts to send it's heartbeat to the rest of it's peers. This is to simulate the unreliability of the network where packets may be dropped.

The implementation uses a monitoring thread to watch for any unhealhy peers and if it's the leader then initiates the flow to the peer from the view.

All other commnunications regarding the membership have been implmented with TCP sockets.

# Design Decisions

- The View is being stored as a linked list for the ease of printing, adding and removing members

# State Diagram

Please refer to Membership service.png in root.
