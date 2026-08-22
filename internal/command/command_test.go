package command

import (
	"bytes"
	"testing"
)

func TestMutationRoundTrip(t *testing.T) {
	want := Mutation{
		ClientID:  42,
		Sequence:  7,
		Operation: Put,
		Key:       "user:\x00one",
		Value:     "value\x00two",
	}
	encoded, err := EncodeMutation(want)
	if err != nil {
		t.Fatalf("EncodeMutation: %v", err)
	}
	got, err := DecodeMutation(encoded)
	if err != nil {
		t.Fatalf("DecodeMutation: %v", err)
	}
	if got != want {
		t.Fatalf("decoded mutation = %#v; want %#v", got, want)
	}
}

func TestDecodeRejectsCorruptPayload(t *testing.T) {
	encoded, err := EncodeMutation(Mutation{ClientID: 1, Sequence: 1, Operation: Delete, Key: "key"})
	if err != nil {
		t.Fatalf("EncodeMutation: %v", err)
	}

	for _, data := range [][]byte{
		nil,
		encoded[:5],
		append(append([]byte(nil), encoded...), 0),
	} {
		if _, err := DecodeMutation(data); err == nil {
			t.Fatalf("DecodeMutation(%v) succeeded; want error", data)
		}
	}

	wrongType, err := Encode(Envelope{Version: CurrentVersion, Type: 2, Payload: []byte("payload")})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if _, err := DecodeMutation(wrongType); err == nil {
		t.Fatal("DecodeMutation accepted an unexpected command type")
	}

	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(decoded.Payload, encoded[envelopeHeaderSize:]) {
		t.Fatal("Decode did not preserve payload")
	}
}
