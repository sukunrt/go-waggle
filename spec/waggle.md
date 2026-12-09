---
status: experimental
---

# Waggle: Messaging Layer for Building PubSub Protocols

## Overview

Waggle is a low level messaging protocol which can be used to build pubsub protocols. It
defines a way to run topics on different streams and a simple message format. The message
format is defined to conveniently reconstruct large objects by segmentation or reconcile a
set of objects by exchanging bitmaps. This simple thin messaging layer allows for running
a variety of pubsub protocols on top of waggle.

## Motivations and Prior Work

Gossipsub performs poorly for large messages in bandwidth constrained environments because
of its store and forward nature and its reliance on pushing as opposed to pulling missing
messages. Partial Message Extension was defined on Gossipsub to address some of these
problems. However, integrating partial messages with plain gossipsub has made the
implementation very complex and has also led to an awkward split in state handling between
the application and gossipsub. Most implementations also have the same mesh parameters for
all the topics making topic level optimizations more difficult.

Waggle is a lower level primitive that allows applications to easily define their
broadcast protocol on top of it. It makes very few assumptions regarding the message
semantics allowing the application more control over the broadcast. To reduce
implementation complexity, waggle intentionally abandons a GossipSub like mesh letting the
application send any message to any connected peer.

## Topic Membership

Topics define independent dissemination scopes within the network. Each topic is carried
on its own dedicated stream. A node subscribing to multiple topics, opens a separate
stream for each topic.

To subscribe to messages for a topic from a peer, the node opens a new stream to the peer
and sends a `TopicSubscription` message with the TopicID on the stream. From this point
onwards, from the perspective of the initiating node, this stream is a read only stream
and is only used to receive messages for the topic from the peer. The TopicID MUST NOT be
more than 1024 bytes. If a node receives multiple streams for a topic from the same peer
it MUST keep the stream with the highest stream ID and reset any other streams for the
same topic.

Nodes can send messages for topics they're not subscribed to. Nodes MUST support receiving
messages from peers who are not subscribed to the topic.

To unsubscribe from a topic, a node resets the corresponding stream, with error code
`UNSUBSCRIBE` indicating that it no longer wishes to receive messages for that topic.

As waggle doesn't provide any topic negotiation, nodes SHOULD open streams for all the
topics they're subscribed to with all their peers irrespective of whether the peer is
subscribed to the topic or not. Nodes receiving these streams can reset them for topics
they will never interact on with the error code `NOT_INTERESTED`. Nodes MUST NOT reset
streams if they intend to interact with the peer on the topic in future as there is no
provision to reopen the topic stream.

## Messages

To send a message to a subscribed peer, nodes send `ObjectPieces` message on the peer's
topic stream.

### Semantics

Waggle doesn't enforce any restrictions on the contents of the message. The semantics of
the fields are left entirely to the application. However there's a suggested usage that
aims to simplify the common use cases of sharing a large segmented object or reconciling a
set of messages.

This guideline is merely suggestive and applications MAY deviate from this usage. The
`objectID` field of the message should be used to refer to the object or the set of
messages. The `piecesMetadata` should be used to share the available pieces of a message
or the set of available messages, request specific pieces, and share some header
information to validate the `objectID`. The `pieces` should be used for the message data
itself.

For example, to broadcast attestations:

- `objectID`: the AttestationData root.
- `piecesMetadata`: an application-defined message with two fields. `available` marks the
  validators in the committee whose attestations the node has. `request` is the list of
  validators whose attestations the node wants from the peer.
- `pieces`: the attestations.

For example, to broadcast execution payload chunks:

- `objectID`: the hash tree root of the beacon block whose bid commits to the payload.
- `piecesMetadata`: an application-defined message with three fields. `slot` is the slot
  of the beacon block. `available` marks the chunks of the payload that the node has.
  `request` marks the chunks that the node wants from the peer.
- `pieces`: one chunk of the payload, with its index and its inclusion proof.

### Peer State

Maintaining peer state regarding the messages or message pieces peers have or have
requested is left to the application.

### Head of Line Blocking

Both `piecesMetadata`, which is data about the state of the object on the peer, and the
`pieces`, the object data itself, are sent on the same stream. This introduces some head
of line blocking on a single stream. This tradeoff was chosen to reduce implementation
complexity as in practice large object segmentation reduces head of line blocking
significantly.

## Peer Discovery

Peer discovery is outside the scope of this protocol. The protocol assumes that peers have
an existing set of connected peers with which they can exchange subscriptions, metadata,
and object pieces. Applications and deployments can use dedicated peer discovery
mechanisms, such as Distributed Hash Tables (DHTs) or other discovery protocols, to
identify and establish connections with peers.

## Peer Scoring

This protocol does not define a peer scoring system or prescribe how peers should be
ranked, trusted, or penalized.

## Suggested API

This section is a guideline and implementations can differ. Implementations should provide
a way to send a specific message to a specific peer, and a way to know when a peer can
accept more messages. The topic API of the Go implementation is:

```go
// SendMessage queues msg for peer p. The message is dropped if p has no topic
// stream to this node or if the send queue for p is full.
func (t *Topic) SendMessage(p PeerID, msg *pb.ObjectPieces)

// ReceiveMessage blocks until the next message arrives. It returns the sender.
func (t *Topic) ReceiveMessage() (PeerID, *pb.ObjectPieces)

// PeersWithCapacity returns the peers that have a free send slot.
func (t *Topic) PeersWithCapacity() []PeerID

// GetPeerCapacity returns the number of free send slots for peer p.
func (t *Topic) GetPeerCapacity(p PeerID) (int, error)

// onSendComplete is a callback that the application gives to the topic at creation.
// The topic calls it each time it writes a message to the stream of peer p. Each call
// frees one send slot for p, so the application can track the queue length of each peer.
onSendComplete func(ctx context.Context, p PeerID)
```

## libp2p

On libp2p, nodes advertise support for Waggle with the protocol ID `/waggle/1.0`. Each
topic stream is a libp2p stream negotiated with this protocol ID.

## Wire Format

The protocol uses Protocol Buffers (protobuf) as its wire format. Messages are encoded
using the following schema:

```protobuf
syntax = "proto3";

message TopicSubscription {
  bytes topicID = 1;
}

message ObjectPieces {
  optional bytes objectID = 1;
  optional bytes piecesMetadata = 2;
  optional bytes pieces = 3;
}
```

## Framing

Messages are sent on the wire prefixed by their length as an unsigned [varint], as
defined by Protocol Buffers.

## Error Codes

| Name             | Code         | Use                                        |
|------------------|--------------|--------------------------------------------|
| `UNSUBSCRIBE`    | `0x8ef53bcf` | The node unsubscribes from the topic.      |
| `NOT_INTERESTED` | `0x8ef53bd0` | The node will never interact on the topic. |

[varint]: https://developers.google.com/protocol-buffers/docs/encoding
