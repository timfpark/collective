// Independent DPC-6a fixture for exactly two direct slots. No account or key inputs.
package main

import (
	"bytes"
	"crypto/hpke"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"log"
	"os"
)

const info = "Collective DPC-4 synthetic access grant"
const cidSize = 35
const grantSize = 1 + cidSize + 1 + 32

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func cid(raw []byte) []byte {
	digest := sha256.Sum256(raw)
	return append([]byte{0x81, 0x81, 32}, digest[:]...)
}

func encode(target []byte, slots [2][]byte) []byte {
	raw := append([]byte{0x81, 1}, target...)
	raw = append(raw, 0x81, 0x82, 0, 0)
	raw = append(raw, "\xd7\x67\xac\xf7\xbf\x5c\x45\xe5\x88\x5c\x6d\xc4\xfd\x70\xe5\xd7"...)
	raw = append(raw, "\x0faccess-envelope\x01\x00"...)
	raw = append(raw, target...)
	raw = append(raw, 2)
	for _, slot := range slots {
		raw = binary.AppendUvarint(raw, uint64(len(slot)))
		raw = append(raw, slot...)
	}
	return append(raw, 0, 0)
}

func readEnvelope(encSize int) ([]byte, [2][]byte) {
	const prefix = 111 // Through the slot count, including both copies of the target.
	record := 2 + encSize + grantSize + 16
	size := cidSize + prefix + 2*record + 2
	input, err := io.ReadAll(io.LimitReader(os.Stdin, int64(size+1)))
	check(err)
	if len(input) != size || !bytes.Equal(input[:cidSize], cid(input[cidSize:])) {
		log.Fatal("wrong envelope size or CID")
	}
	raw := input[cidSize:]
	target := raw[2 : 2+cidSize]
	slots := [2][]byte{
		raw[prefix+2 : prefix+record],
		raw[prefix+record+2 : prefix+2*record],
	}
	if !bytes.HasPrefix(target, []byte{0x81, 0x81, 32}) || bytes.Compare(slots[0], slots[1]) >= 0 ||
		!bytes.Equal(raw, encode(target, slots)) {
		log.Fatal("noncanonical direct envelope")
	}
	return target, slots
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("specify mlkem768 or xwing")
	}
	var kem hpke.KEM
	var encSize int
	switch os.Args[1] {
	case "mlkem768":
		kem, encSize = hpke.MLKEM768(), 1088
	case "xwing":
		kem, encSize = hpke.MLKEM768X25519(), 1120
	default:
		log.Fatal("unknown recipient profile")
	}
	target, slots := readEnvelope(encSize)
	keyedTarget := append([]byte{1}, target...)
	keyedTarget = append(keyedTarget, 32)
	kdf, aead := hpke.HKDFSHA256(), hpke.ChaCha20Poly1305()
	var grant []byte
	var used [2]bool
	var reply [2][]byte
	for i := range reply {
		key, err := kem.DeriveKeyPair(bytes.Repeat([]byte{byte(i + 1)}, 64))
		check(err)
		hits := 0
		for j, slot := range slots {
			open := func(aad []byte) ([]byte, error) {
				r, err := hpke.NewRecipient(slot[:encSize], key, kdf, aead, []byte(info))
				check(err)
				return r.Open(aad, slot[encSize:])
			}
			plain, err := open(target)
			if err != nil {
				continue // The other reader's slot must not open.
			}
			if used[j] || len(plain) != grantSize || !bytes.HasPrefix(plain, keyedTarget) ||
				(grant != nil && !bytes.Equal(grant, plain)) {
				log.Fatal("ambiguous or incorrect capability")
			}
			if _, err := open(nil); err == nil {
				log.Fatal("grant opened without target binding")
			}
			hits++
			used[j], grant = true, plain
		}
		if hits != 1 {
			log.Fatal("expected one matching slot per reader")
		}
		enc, sender, err := hpke.NewSender(key.PublicKey(), kdf, aead, []byte(info))
		check(err)
		sealed, err := sender.Seal(target, grant)
		check(err)
		reply[i] = append(enc, sealed...)
	}
	if bytes.Compare(reply[0], reply[1]) > 0 {
		reply[0], reply[1] = reply[1], reply[0]
	}
	raw := encode(target, reply)
	_, err := os.Stdout.Write(append(cid(raw), raw...))
	check(err)
}
