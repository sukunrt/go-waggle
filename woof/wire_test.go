package woof

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"github.com/sukunrt/go-waggle/pb"
)

func randBytes(seed uint64, n int) []byte {
	b := make([]byte, n)
	r := rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8), byte(seed >> 16), byte(seed >> 24)})
	r.Read(b)
	return b
}

func TestConstants(t *testing.T) {
	require.Equal(t, 16384, MaxProofChunkSize)
	require.Equal(t, 197, proofChunkFixedSize)
	require.Equal(t, 23276, MaxPieceLength)
	require.Equal(t, MaxCompressedLen(MaxPieceLength)+1024, MaxMessageSize)
	require.Equal(t, snappy.MaxEncodedLen(MaxPieceLength), MaxCompressedLen(MaxPieceLength))
	// SignedAggregateAndProof bound less the proof and its offset, plus the root.
	require.Equal(t, 1_055_231-(1_048_576+4)+32, MaxSignedAggregateHeaderSize)
}

func TestAggregateIDCodec(t *testing.T) {
	id := AggregateID{Slot: 1 << 40, AggregatorIndex: 77}
	for i := range id.HeaderRoot {
		id.HeaderRoot[i] = byte(i + 1)
	}
	b := id.Marshal()
	require.Len(t, b, 48)
	require.Equal(t, uint64(1<<40), binary.LittleEndian.Uint64(b))
	require.Equal(t, uint64(77), binary.LittleEndian.Uint64(b[8:]))
	require.Equal(t, id.HeaderRoot[:], b[16:])
	got, err := UnmarshalAggregateID(b)
	require.NoError(t, err)
	require.Equal(t, id, got)
	for _, n := range []int{0, 47, 49} {
		_, err := UnmarshalAggregateID(make([]byte, n))
		require.Error(t, err, "len %d", n)
	}
}

func TestMetadataCodec(t *testing.T) {
	md := ProofChunkMetadata{Have: 1 | 1<<9 | 1<<63, Request: 1 << 2}
	b := md.Marshal()
	require.Equal(t, []byte{0x01, 0x02, 0, 0, 0, 0, 0, 0x80, 0x04, 0, 0, 0, 0, 0, 0, 0}, b)
	got, err := UnmarshalProofChunkMetadata(b)
	require.NoError(t, err)
	require.Equal(t, md, got)
	for _, n := range []int{0, 8, 15, 17} {
		_, err := UnmarshalProofChunkMetadata(make([]byte, n))
		require.Error(t, err, "len %d", n)
	}
}

func testChunk(n int) ProofChunk {
	c := ProofChunk{Index: 5, Chunk: randBytes(uint64(n), n)}
	for i := range c.InclusionProof {
		c.InclusionProof[i][0] = byte(i + 1)
	}
	return c
}

func TestAggregatePieceCodec(t *testing.T) {
	c := testChunk(100)
	p := AggregatePiece{Chunk: c}
	b := p.Marshal()
	require.Len(t, b, 8+197+100)
	require.Equal(t, uint32(8), binary.LittleEndian.Uint32(b))
	require.Equal(t, uint32(8), binary.LittleEndian.Uint32(b[4:]))
	require.Equal(t, byte(5), b[8])
	require.Equal(t, uint32(197), binary.LittleEndian.Uint32(b[9:]))
	got, err := UnmarshalAggregatePiece(b)
	require.NoError(t, err)
	require.Nil(t, got.SignedHeader)
	require.Equal(t, c, got.Chunk)

	p.SignedHeader = randBytes(1, 2843)
	b = p.Marshal()
	require.Len(t, b, 8+4+2843+197+100)
	require.Equal(t, uint32(8+4+2843), binary.LittleEndian.Uint32(b[4:]))
	require.Equal(t, uint32(4), binary.LittleEndian.Uint32(b[8:]))
	got, err = UnmarshalAggregatePiece(b)
	require.NoError(t, err)
	require.Equal(t, p, got)

	empty := AggregatePiece{Chunk: ProofChunk{Index: 63}}
	got, err = UnmarshalAggregatePiece(empty.Marshal())
	require.NoError(t, err)
	require.Empty(t, got.Chunk.Chunk)
	require.Equal(t, uint8(63), got.Chunk.Index)

	maxPiece := AggregatePiece{SignedHeader: randBytes(2, MaxSignedAggregateHeaderSize), Chunk: testChunk(MaxProofChunkSize)}
	require.Len(t, maxPiece.Marshal(), MaxPieceLength)
	_, err = UnmarshalAggregatePiece(maxPiece.Marshal())
	require.NoError(t, err)
}

func TestAggregatePieceMalformed(t *testing.T) {
	valid := AggregatePiece{SignedHeader: []byte{1, 2, 3}, Chunk: testChunk(10)}.Marshal()
	mod := func(f func(b []byte) []byte) []byte { return f(bytes.Clone(valid)) }
	put := func(b []byte, off int, v uint32) []byte { binary.LittleEndian.PutUint32(b[off:], v); return b }
	cases := map[string][]byte{
		"empty":             nil,
		"short":             valid[:7],
		"first offset 4":    mod(func(b []byte) []byte { return put(b, 0, 4) }),
		"first offset 12":   mod(func(b []byte) []byte { return put(b, 0, 12) }),
		"second offset < 8": mod(func(b []byte) []byte { return put(b, 4, 7) }),
		"second offset max": mod(func(b []byte) []byte { return put(b, 4, 0xffffffff) }),
		"two headers":       mod(func(b []byte) []byte { return put(b, 8, 8) }),
		"list offset 0":     mod(func(b []byte) []byte { return put(b, 8, 0) }),
		"list offset 3":     mod(func(b []byte) []byte { return put(b, 8, 3) }),
		"list too short":    mod(func(b []byte) []byte { b = put(b, 4, 10); return append(b[:10], b[15:]...) }),
		"empty header":      mod(func(b []byte) []byte { b = put(b, 4, 12); return append(b[:12], b[15:]...) }),
		"chunk short":       valid[:len(valid)-10-1],
		"chunk offset":      mod(func(b []byte) []byte { return put(b, 15+1, 198) }),
		"header too large": AggregatePiece{SignedHeader: make([]byte, MaxSignedAggregateHeaderSize+1),
			Chunk: testChunk(1)}.Marshal(),
		"chunk too large": AggregatePiece{Chunk: testChunk(MaxProofChunkSize + 1)}.Marshal(),
	}
	for name, b := range cases {
		_, err := UnmarshalAggregatePiece(b)
		require.Error(t, err, name)
	}
}

func TestPiecesCompression(t *testing.T) {
	p := AggregatePiece{SignedHeader: randBytes(3, 2843), Chunk: testChunk(5760)}
	enc := EncodePieces(p)
	got, err := DecodePieces(enc)
	require.NoError(t, err)
	require.Equal(t, p, got)

	maxPiece := AggregatePiece{SignedHeader: randBytes(4, MaxSignedAggregateHeaderSize), Chunk: testChunk(MaxProofChunkSize)}
	enc = EncodePieces(maxPiece)
	_, err = DecodePieces(enc)
	require.NoError(t, err)
	id := AggregateID{Slot: 1<<64 - 1, AggregatorIndex: 1<<64 - 1}
	msg := &pb.ObjectPieces{ObjectID: id.Marshal(), PiecesMetadata: ProofChunkMetadata{}.Marshal(), Pieces: enc}
	require.LessOrEqual(t, frameSize(msg), MaxMessageSize)

	// The uncompressed length is checked before decompression.
	tooLong := binary.AppendUvarint(nil, MaxPieceLength+1)
	tooLong = append(tooLong, make([]byte, 64)...)
	_, err = DecodePieces(tooLong)
	require.Error(t, err)

	// pieces must not exceed max_compressed_len of its uncompressed length.
	small := snappy.Encode(nil, AggregatePiece{Chunk: testChunk(0)}.Marshal())
	n, err := snappy.DecodedLen(small)
	require.NoError(t, err)
	padded := append(bytes.Clone(small), make([]byte, MaxCompressedLen(n)-len(small)+1)...)
	_, err = DecodePieces(padded)
	require.Error(t, err)

	for name, b := range map[string][]byte{
		"empty":       nil,
		"bad varint":  {0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		"bad snappy":  {10, 0xff, 0xff},
		"bad ssz":     snappy.Encode(nil, []byte{1, 2, 3}),
		"short block": small[:len(small)-1],
	} {
		_, err := DecodePieces(b)
		require.Error(t, err, name)
	}
}

// naiveRoot is hash_tree_root of Vector[Bytes32, 64], computed by recursion.
func naiveRoot(leaves []Root) Root {
	if len(leaves) == 1 {
		return leaves[0]
	}
	l, r := naiveRoot(leaves[:len(leaves)/2]), naiveRoot(leaves[len(leaves)/2:])
	return sha256.Sum256(append(l[:], r[:]...))
}

func naiveChunksRoot(proof []byte) Root {
	cs := (len(proof) + 63) / 64
	leaves := make([]Root, 64)
	for i := range leaves {
		start := min(i*cs, len(proof))
		leaves[i] = sha256.Sum256(proof[start:min(start+cs, len(proof))])
	}
	return naiveRoot(leaves)
}

func TestChunking(t *testing.T) {
	for _, tc := range []struct {
		l, size, nonEmpty, last int
	}{
		{0, 0, 0, 0},
		{1, 1, 1, 1},
		{10, 1, 10, 1},
		{63, 1, 63, 1},
		{64, 1, 64, 1},
		{65, 2, 33, 1},
		{130, 3, 44, 1},
		{368640, 5760, 64, 5760},
		{368641, 5761, 64, 368641 - 63*5761},
		{MaxStarkProofSize, MaxProofChunkSize, 64, MaxProofChunkSize},
	} {
		proof := randBytes(uint64(tc.l), tc.l)
		chunks := ComputeProofChunks(proof)
		nonEmpty := 0
		for i, c := range chunks {
			require.LessOrEqual(t, len(c), tc.size, "l %d chunk %d", tc.l, i)
			require.Equal(t, chunkLen(tc.l, i), len(c))
			if len(c) > 0 {
				nonEmpty++
				if i == tc.nonEmpty-1 {
					require.Equal(t, tc.last, len(c), "l %d last chunk", tc.l)
				} else {
					require.Equal(t, tc.size, len(c), "l %d chunk %d", tc.l, i)
				}
			}
		}
		require.Equal(t, tc.nonEmpty, nonEmpty, "l %d", tc.l)

		root := ComputeProofChunksRoot(proof)
		require.Equal(t, naiveChunksRoot(proof), root, "l %d", tc.l)
		pcs, root2 := ProofChunks(proof)
		require.Equal(t, root, root2)
		for i, pc := range pcs {
			require.True(t, VerifyProofChunkInclusionProof(pc, root), "l %d chunk %d", tc.l, i)
		}
		got, ok := ReconstructProof(&chunks)
		require.True(t, ok, "l %d", tc.l)
		require.Equal(t, len(proof), len(got))
		require.True(t, bytes.Equal(proof, got))
	}

	empty := make([]Root, 64)
	for i := range empty {
		empty[i] = sha256.Sum256(nil)
	}
	require.Equal(t, naiveRoot(empty), ComputeProofChunksRoot(nil))
}

func TestInclusionProof(t *testing.T) {
	proof := randBytes(9, 1000)
	pcs, root := ProofChunks(proof)
	pc := pcs[17]
	require.True(t, VerifyProofChunkInclusionProof(pc, root))

	bad := pc
	bad.Chunk = append(bytes.Clone(pc.Chunk), 0)
	require.False(t, VerifyProofChunkInclusionProof(bad, root))
	bad = pc
	bad.Index = 16
	require.False(t, VerifyProofChunkInclusionProof(bad, root))
	bad = pc
	bad.InclusionProof[3][0] ^= 1
	require.False(t, VerifyProofChunkInclusionProof(bad, root))
	require.False(t, VerifyProofChunkInclusionProof(pc, Root{}))

	// The index bound is load-bearing: the branch check reads only the low 6 bits.
	alias := pc
	alias.Index = 17 + 64
	require.True(t, VerifyProofChunkInclusionProof(alias, root))

	// Trailing empty chunks have the same leaf, so an empty chunk verifies at each of their indexes.
	short, sroot := ProofChunks(randBytes(1, 10))
	for i := 10; i < 64; i++ {
		require.Empty(t, short[i].Chunk)
		require.True(t, VerifyProofChunkInclusionProof(short[i], sroot))
	}
}

func TestReconstructLengths(t *testing.T) {
	proof := randBytes(5, 130)
	chunks := ComputeProofChunks(proof)
	got, ok := ReconstructProof(&chunks)
	require.True(t, ok)
	require.Equal(t, proof, got)

	// Same bytes, other split: the root differs, and the length check finds it.
	moved := chunks
	moved[0] = proof[:2]
	moved[1] = proof[2:6]
	require.Equal(t, 130, func() int {
		n := 0
		for _, c := range moved {
			n += len(c)
		}
		return n
	}())
	_, ok = ReconstructProof(&moved)
	require.False(t, ok)
	require.NotEqual(t, buildTree(&moved)[6][0], ComputeProofChunksRoot(proof))

	var trailing [TotalProofChunks][]byte
	trailing[63] = []byte{1}
	_, ok = ReconstructProof(&trailing)
	require.False(t, ok)

	var none [TotalProofChunks][]byte
	got, ok = ReconstructProof(&none)
	require.True(t, ok)
	require.Empty(t, got)
}

func FuzzUnmarshalAggregatePiece(f *testing.F) {
	f.Add(AggregatePiece{Chunk: testChunk(3)}.Marshal())
	f.Add(AggregatePiece{SignedHeader: []byte{9}, Chunk: testChunk(0)}.Marshal())
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := UnmarshalAggregatePiece(b)
		if err != nil {
			return
		}
		require.Equal(t, b, p.Marshal())
	})
}

func FuzzDecodePieces(f *testing.F) {
	f.Add(EncodePieces(AggregatePiece{Chunk: testChunk(3)}))
	f.Add([]byte{0xff, 0xff, 0x01})
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := DecodePieces(b)
		if err != nil {
			return
		}
		require.LessOrEqual(t, len(p.Marshal()), MaxPieceLength)
	})
}
