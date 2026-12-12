# Installation and Execution

==TODO==

----

# Project Proposal

## 1. Architectural Model

- Servers have a bidirectional ring topology and a unique ID
- Leader is an elected server and part of the ring.
- Each server owns one or multiple chats, one chat cannot be owned by multiple servers.
- Clients are part of one or multiple Chats
  ==TODO multiple chats:== How? Can our client implementation do that?
- Leader performs load balancing and coordinates transfer of chat ownership
- Server and clients joining: see "Dynamic Discovery"
- Leader election: see "Voting"

## 2. Dynamic Discovery

#### Client Join

- LAN-Network-Broadcast
	- Client Broadcast: username, chat id, address
	- Leader responds with:
		- Error: unknown chat id, duplicate username
		- Responsible server (server that owns the desired chat)
- ==TODO:== Handling of stale server address response:
- ==TODO:== Handling duplicate responses:
- ==TODO:== Handling of no response:

#### Server Join

- LAN-Network-Broadcast
  	- Server broadcasts its own virtual node id (a uuid)
  	- Leader responds with accept/deny
  	- If accept, the accept message includes the current ring, so the new server can build the ring too and contact relevant servers.
  	- If accept, leader sorts the new server into the ring and publishes the new servers virtual node id to all other servers, so they can each sort the new server into the ring
- Sorting a server into the ring means in this case distributing/destroying backups to conform the bidirectional ring.

## 3. Fault Tolerance

#### Backup Scheme

- Two replica servers: left and right.
- Replicas contain the full chat.
- Reliable-Ordered-Multicast of updates to replica-servers.
- The chat-owning-server sequences updates.
- Both replicas must accept the change otherwise.
- A replica may be promoted to the chat-owning-server after a crash.

#### Server Crashes

- **Server has:**
	- Current membership epoch
	- Heartbeat interval (1s)
	- Failure timeout (e.g. 3 heartbeats)
- **Suspected crash & interrupted ring topology:**
	- Freeze communication with server and request confirmation from other servers.
	- Start new epoch: Remove server, recalculate topology and start leader election if crashed server was a leader.
	- Reassign replicas and transfer state.
	- Notify clients.
- **Old leader (after suspected leader crash):**
	- Leader and Followers: Reject operations with incorrect epoch.
	- Join as new server.
- **Rejoining as a Server:**
	- ==TODO Rejoin:== What to do with the current state?

#### Client Crashes

- Client can rejoin and request missed messages with chat sequence number.

## 4. Voting (Leader Election)

- ==TODO LCR assumptions:== async ring, FIFO channels, ***no crashes***, uniquely identified nodes
- ==TODO missed election message:== What happens if the election message reaches a failed or rejoining node?
- ==TODO Overlapping elections:== How to prevent two leaders in overlapping elections?
- *Safety* = as at most one leader, *liveness* = eventual election
	- ==TODO safety & liveness:== How to solve both?
- ==TODO unique IDs:== How?
- Membership-Epoch System needed?
	- Epoch ID with members (servers)
	- Increment epoch on every topology, leader and membership change

## 5. Reliable Ordered Multicast

- **Client-server communication:**
	- Reliable one-to-one TCP. ==TODO: reliable multicast?==
	- ==TODO Ordering:== is FIFO, Causal, Total (usually not needed for chat)?
- **Server-server communication:**
	- Reliable totally ordered multicast among servers, so all replicas apply updates in the same order.
- **Heartbeats / Discovery:**
	- Best effort, with timeouts and epochs (see "Fault Tolerance")

----

# Known Implementation Issues

## 1. Architectural Model

- [ ] Not implemented
- [ ] 
## 2. Dynamic Discovery

- Current: Broadcasts and accepts the first server response
- [ ] Check Tutorial:
	- [ ] What address does the server need to bind to
	- [ ] How to query the subnet-broadcast address

## 3. Fault Tolerance

- [ ] Basically none

## 4. Voting

- [ ] Not implemented

## 5. Reliable Ordered Multicast

- [ ] Not implemented
- [ ] `sendall` plus dropping on timeout is not reliable delivery
