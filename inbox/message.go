package inbox

import (
	"context"
	"time"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/net/peer"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type InboxPacketType int

const (
	InboxPacketTypeDefault InboxPacketType = iota
)

func (t InboxPacketType) String() string {
	names := [...]string{"Default"}
	if t < 0 || int(t) >= len(names) {
		return "Unknown"
	}
	return names[t]
}

type InboxKeyType int

const (
	InboxKeyTypeEd25519 InboxKeyType = iota
)

func (t InboxKeyType) String() string {
	names := [...]string{"Ed25519"}
	if t < 0 || int(t) >= len(names) {
		return "Unknown"
	}
	return names[t]
}

type InboxPayloadType int

const (
	InboxPayloadTypeSpaceInvite InboxPayloadType = iota
	InboxPayloadTypeRegularInvite
)

func (t InboxPayloadType) String() string {
	names := [...]string{"SpaceInvite", "RegularInvite"}
	if t < 0 || int(t) >= len(names) {
		return "Unknown"
	}
	return names[t]
}

type InboxMessage struct {
	Id         primitive.ObjectID `bson:"_id,omitempty"`
	PacketType InboxPacketType    `bson:"packetType"`
	Packet     InboxPacket        `bson:"packet"`
}

type InboxPacket struct {
	KeyType          InboxKeyType `bson:"keyType"`
	SenderIdentity   string       `bson:"senderIdentity"`
	ReceiverIdentity string       `bson:"receiverIdentity"`
	SenderSignature  []byte       `bson:"senderSignature"`
	Payload          InboxPayload `bson:"payload"`
}

type InboxPayload struct {
	PayloadType InboxPayloadType `bson:"payloadType"`
	Timestamp   int64            `bson:"timestamp"`
	Body        []byte           `bson:"body"`
}

// InboxMessageFromRequest converts an incoming RPC request into an InboxMessage bound to the caller's identity.
func InboxMessageFromRequest(ctx context.Context, in *coordinatorproto.InboxAddMessageRequest) (message *InboxMessage) {
	if in.GetMessage().GetPacket().GetPayload() == nil {
		return nil
	}
	accountPubKey, err := peer.CtxPubKey(ctx)
	if err != nil {
		return nil
	}

	message = &InboxMessage{
		PacketType: InboxPacketType(in.Message.PacketType),
		Packet: InboxPacket{
			KeyType:          InboxKeyType(in.Message.Packet.KeyType),
			SenderSignature:  in.Message.Packet.SenderSignature,
			SenderIdentity:   accountPubKey.Account(),
			ReceiverIdentity: in.Message.Packet.ReceiverIdentity,
			Payload: InboxPayload{
				PayloadType: InboxPayloadType(in.Message.Packet.Payload.PayloadType),
				Timestamp:   time.Now().Unix(),
				Body:        in.Message.Packet.Payload.Body,
			},
		},
	}
	return
}

// InboxMessageToResponse converts a stored InboxMessage into its wire representation.
func InboxMessageToResponse(msg *InboxMessage) *coordinatorproto.InboxMessage {
	if msg == nil {
		return nil
	}
	return &coordinatorproto.InboxMessage{
		Id:         msg.Id.Hex(),
		PacketType: coordinatorproto.InboxPacketType(msg.PacketType),
		Packet: &coordinatorproto.InboxPacket{
			KeyType:          coordinatorproto.InboxKeyType(msg.Packet.KeyType),
			SenderIdentity:   msg.Packet.SenderIdentity,
			ReceiverIdentity: msg.Packet.ReceiverIdentity,
			SenderSignature:  msg.Packet.SenderSignature,
			Payload: &coordinatorproto.InboxPayload{
				PayloadType: coordinatorproto.InboxPayloadType(msg.Packet.Payload.PayloadType),
				Timestamp:   msg.Packet.Payload.Timestamp,
				Body:        msg.Packet.Payload.Body,
			},
		},
	}
}
