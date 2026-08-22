// Package command defines the versioned bytes replicated by Raft.
package command

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	// CurrentVersion is the only envelope version understood by this binary.
	CurrentVersion uint8 = 1

	// KVMutationType identifies a replicated KV write or delete.
	KVMutationType Type = 1

	envelopeHeaderSize = 6
	mutationHeaderSize = 25
)

type Type uint8

type MutationOperation uint8

const (
	Put MutationOperation = iota + 1
	Delete
)

type Envelope struct {
	Version uint8
	Type    Type
	Payload []byte
}

type Mutation struct {
	ClientID  uint64
	Sequence  uint64
	Operation MutationOperation
	Key       string
	Value     string
}

func Encode(envelope Envelope) ([]byte, error) {
	if envelope.Version != CurrentVersion {
		return nil, fmt.Errorf("unsupported command version %d", envelope.Version)
	}
	if envelope.Type == 0 {
		return nil, errors.New("command type is required")
	}
	if uint64(len(envelope.Payload)) > math.MaxUint32 {
		return nil, errors.New("command payload exceeds 4 GiB")
	}

	data := make([]byte, envelopeHeaderSize+len(envelope.Payload))
	data[0] = envelope.Version
	data[1] = byte(envelope.Type)
	binary.BigEndian.PutUint32(data[2:6], uint32(len(envelope.Payload)))
	copy(data[envelopeHeaderSize:], envelope.Payload)
	return data, nil
}

func Decode(data []byte) (Envelope, error) {
	if len(data) < envelopeHeaderSize {
		return Envelope{}, errors.New("command envelope is truncated")
	}
	version := data[0]
	if version != CurrentVersion {
		return Envelope{}, fmt.Errorf("unsupported command version %d", version)
	}
	commandType := Type(data[1])
	if commandType == 0 {
		return Envelope{}, errors.New("command type is required")
	}
	payloadLength := int(binary.BigEndian.Uint32(data[2:6]))
	if len(data) != envelopeHeaderSize+payloadLength {
		return Envelope{}, errors.New("command envelope payload length does not match data")
	}
	return Envelope{
		Version: version,
		Type:    commandType,
		Payload: append([]byte(nil), data[envelopeHeaderSize:]...),
	}, nil
}

func EncodeMutation(mutation Mutation) ([]byte, error) {
	if mutation.ClientID == 0 {
		return nil, errors.New("client ID is required")
	}
	if mutation.Sequence == 0 {
		return nil, errors.New("sequence is required")
	}
	if mutation.Operation != Put && mutation.Operation != Delete {
		return nil, fmt.Errorf("unsupported mutation operation %d", mutation.Operation)
	}
	if uint64(len(mutation.Key)) > math.MaxUint32 || uint64(len(mutation.Value)) > math.MaxUint32 {
		return nil, errors.New("mutation key or value exceeds 4 GiB")
	}

	payload := make([]byte, mutationHeaderSize+len(mutation.Key)+len(mutation.Value))
	binary.BigEndian.PutUint64(payload[0:8], mutation.ClientID)
	binary.BigEndian.PutUint64(payload[8:16], mutation.Sequence)
	payload[16] = byte(mutation.Operation)
	binary.BigEndian.PutUint32(payload[17:21], uint32(len(mutation.Key)))
	binary.BigEndian.PutUint32(payload[21:25], uint32(len(mutation.Value)))
	copy(payload[mutationHeaderSize:], mutation.Key)
	copy(payload[mutationHeaderSize+len(mutation.Key):], mutation.Value)

	return Encode(Envelope{Version: CurrentVersion, Type: KVMutationType, Payload: payload})
}

func DecodeMutation(data []byte) (Mutation, error) {
	envelope, err := Decode(data)
	if err != nil {
		return Mutation{}, err
	}
	if envelope.Type != KVMutationType {
		return Mutation{}, fmt.Errorf("unexpected command type %d", envelope.Type)
	}
	if len(envelope.Payload) < mutationHeaderSize {
		return Mutation{}, errors.New("mutation payload is truncated")
	}

	mutation := Mutation{
		ClientID:  binary.BigEndian.Uint64(envelope.Payload[0:8]),
		Sequence:  binary.BigEndian.Uint64(envelope.Payload[8:16]),
		Operation: MutationOperation(envelope.Payload[16]),
	}
	if mutation.ClientID == 0 || mutation.Sequence == 0 {
		return Mutation{}, errors.New("mutation client ID and sequence are required")
	}
	if mutation.Operation != Put && mutation.Operation != Delete {
		return Mutation{}, fmt.Errorf("unsupported mutation operation %d", mutation.Operation)
	}
	keyLength := int(binary.BigEndian.Uint32(envelope.Payload[17:21]))
	valueLength := int(binary.BigEndian.Uint32(envelope.Payload[21:25]))
	if len(envelope.Payload) != mutationHeaderSize+keyLength+valueLength {
		return Mutation{}, errors.New("mutation payload length does not match data")
	}
	mutation.Key = string(envelope.Payload[mutationHeaderSize : mutationHeaderSize+keyLength])
	mutation.Value = string(envelope.Payload[mutationHeaderSize+keyLength:])
	return mutation, nil
}
