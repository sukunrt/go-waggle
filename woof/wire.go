package woof

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math/bits"

	"github.com/golang/snappy"
)

const (
	// TotalProofChunks is TOTAL_PROOF_CHUNKS.
	TotalProofChunks = 64
	// ProofChunkInclusionProofDepth is PROOF_CHUNK_INCLUSION_PROOF_DEPTH.
	ProofChunkInclusionProofDepth = 6
	// MaxStarkProofSize is MAX_STARK_PROOF_SIZE.
	MaxStarkProofSize = 1 << 20
	// MaxProofChunkSize is MAX_PROOF_CHUNK_SIZE.
	MaxProofChunkSize = MaxStarkProofSize / TotalProofChunks
	// MaxSignedAggregateHeaderSize is above MAX_SIGNED_AGGREGATE_HEADER_SIZE (6683) for now, so that
	// a merged aggregate with many claims fits.
	MaxSignedAggregateHeaderSize = 100 * 1024
	// AggregateIDSize is the SSZ size of an AggregateID.
	AggregateIDSize = 48
	// MetadataSize is the SSZ size of a ProofChunkMetadata.
	MetadataSize = 16

	proofChunkFixedSize = 1 + 4 + 32*ProofChunkInclusionProofDepth

	// MaxPieceLength is max_piece_length: an AggregatePiece with the largest header and chunk.
	MaxPieceLength = 4 + 4 + 4 + MaxSignedAggregateHeaderSize + proofChunkFixedSize + MaxProofChunkSize
	// MaxMessageSize is the limit of an encoded waggle message with its length prefix.
	MaxMessageSize = 32 + MaxPieceLength + MaxPieceLength/6 + 1024

	allChunks = ^uint64(0)
)

var (
	errAggregateID = errors.New("woof: bad aggregate id")
	errMetadata    = errors.New("woof: bad metadata")
	errPiece       = errors.New("woof: bad aggregate piece")
	errPieces      = errors.New("woof: bad pieces")
)

// Root is an SSZ root.
type Root [32]byte

// AggregateID is the objectID of an aggregate.
type AggregateID struct {
	Slot            uint64
	AggregatorIndex uint64
	HeaderRoot      Root
}

// ProofChunkMetadata is the piecesMetadata of a message. Bit i is chunk i.
type ProofChunkMetadata struct {
	Have    uint64
	Request uint64
}

// ProofChunk is one chunk of a proof with its index and inclusion proof.
type ProofChunk struct {
	Index          uint8
	Chunk          []byte
	InclusionProof [ProofChunkInclusionProofDepth]Root
}

// AggregatePiece is the pieces content of a message. SignedHeader is nil if the list is empty.
type AggregatePiece struct {
	SignedHeader []byte
	Chunk        ProofChunk
}

// MaxCompressedLen is max_compressed_len of gossipsub, the worst-case Snappy length.
func MaxCompressedLen(n int) int {
	return 32 + n + n/6
}

// Marshal returns the SSZ encoding.
func (id AggregateID) Marshal() []byte {
	b := make([]byte, AggregateIDSize)
	binary.LittleEndian.PutUint64(b, id.Slot)
	binary.LittleEndian.PutUint64(b[8:], id.AggregatorIndex)
	copy(b[16:], id.HeaderRoot[:])
	return b
}

// UnmarshalAggregateID decodes an SSZ AggregateID.
func UnmarshalAggregateID(b []byte) (AggregateID, error) {
	if len(b) != AggregateIDSize {
		return AggregateID{}, errAggregateID
	}
	var id AggregateID
	id.Slot = binary.LittleEndian.Uint64(b)
	id.AggregatorIndex = binary.LittleEndian.Uint64(b[8:])
	copy(id.HeaderRoot[:], b[16:])
	return id, nil
}

// Marshal returns the SSZ encoding.
func (m ProofChunkMetadata) Marshal() []byte {
	b := make([]byte, MetadataSize)
	binary.LittleEndian.PutUint64(b, m.Have)
	binary.LittleEndian.PutUint64(b[8:], m.Request)
	return b
}

// UnmarshalProofChunkMetadata decodes an SSZ ProofChunkMetadata.
func UnmarshalProofChunkMetadata(b []byte) (ProofChunkMetadata, error) {
	if len(b) != MetadataSize {
		return ProofChunkMetadata{}, errMetadata
	}
	return ProofChunkMetadata{Have: binary.LittleEndian.Uint64(b), Request: binary.LittleEndian.Uint64(b[8:])}, nil
}

// Marshal returns the SSZ encoding. SignedHeader must be nil or not empty.
func (p AggregatePiece) Marshal() []byte {
	hl := 0
	if p.SignedHeader != nil {
		hl = 4 + len(p.SignedHeader)
	}
	b := make([]byte, 8+hl+proofChunkFixedSize+len(p.Chunk.Chunk))
	binary.LittleEndian.PutUint32(b, 8)
	binary.LittleEndian.PutUint32(b[4:], uint32(8+hl))
	if p.SignedHeader != nil {
		binary.LittleEndian.PutUint32(b[8:], 4)
		copy(b[12:], p.SignedHeader)
	}
	c := b[8+hl:]
	c[0] = p.Chunk.Index
	binary.LittleEndian.PutUint32(c[1:], proofChunkFixedSize)
	for i, r := range p.Chunk.InclusionProof {
		copy(c[5+32*i:], r[:])
	}
	copy(c[proofChunkFixedSize:], p.Chunk.Chunk)
	return b
}

// UnmarshalAggregatePiece decodes an SSZ AggregatePiece. The result shares memory with b.
// A header of zero bytes is malformed, as no SSZ container has an empty encoding.
func UnmarshalAggregatePiece(b []byte) (AggregatePiece, error) {
	var p AggregatePiece
	if len(b) < 8 {
		return p, errPiece
	}
	off0 := binary.LittleEndian.Uint32(b)
	off1 := uint64(binary.LittleEndian.Uint32(b[4:]))
	if off0 != 8 || off1 < 8 || off1 > uint64(len(b)) {
		return p, errPiece
	}
	if h := b[8:off1]; len(h) > 0 {
		if len(h) <= 4 || binary.LittleEndian.Uint32(h) != 4 || len(h)-4 > MaxSignedAggregateHeaderSize {
			return p, errPiece
		}
		p.SignedHeader = h[4:]
	}
	c := b[off1:]
	if len(c) < proofChunkFixedSize || binary.LittleEndian.Uint32(c[1:]) != proofChunkFixedSize ||
		len(c)-proofChunkFixedSize > MaxProofChunkSize {
		return p, errPiece
	}
	p.Chunk.Index = c[0]
	for i := range p.Chunk.InclusionProof {
		copy(p.Chunk.InclusionProof[i][:], c[5+32*i:])
	}
	p.Chunk.Chunk = c[proofChunkFixedSize:]
	return p, nil
}

// EncodePieces returns the Snappy block compressed SSZ encoding of p.
func EncodePieces(p AggregatePiece) []byte {
	return snappy.Encode(nil, p.Marshal())
}

// DecodePieces checks the size limits, then decompresses and decodes pieces.
func DecodePieces(b []byte) (AggregatePiece, error) {
	n, err := snappy.DecodedLen(b)
	if err != nil || n > MaxPieceLength || len(b) > MaxCompressedLen(n) {
		return AggregatePiece{}, errPieces
	}
	raw, err := snappy.Decode(make([]byte, n), b)
	if err != nil || len(raw) != n {
		return AggregatePiece{}, errPieces
	}
	return UnmarshalAggregatePiece(raw)
}

func chunkSize(l int) int {
	return (l + TotalProofChunks - 1) / TotalProofChunks
}

func chunkLen(l, i int) int {
	cs := chunkSize(l)
	return min(cs, max(0, l-i*cs))
}

// ComputeProofChunks is compute_proof_chunks. The chunks share memory with proof.
func ComputeProofChunks(proof []byte) [TotalProofChunks][]byte {
	var out [TotalProofChunks][]byte
	cs := chunkSize(len(proof))
	for i := range out {
		start := min(i*cs, len(proof))
		end := min(start+cs, len(proof))
		out[i] = proof[start:end:end]
	}
	return out
}

type merkleTree [ProofChunkInclusionProofDepth + 1][]Root

func hashPair(a, b Root) Root {
	var buf [64]byte
	copy(buf[:32], a[:])
	copy(buf[32:], b[:])
	return sha256.Sum256(buf[:])
}

func buildTree(chunks *[TotalProofChunks][]byte) merkleTree {
	var t merkleTree
	t[0] = make([]Root, TotalProofChunks)
	for i, c := range chunks {
		t[0][i] = sha256.Sum256(c)
	}
	for d := 1; d <= ProofChunkInclusionProofDepth; d++ {
		t[d] = make([]Root, len(t[d-1])/2)
		for i := range t[d] {
			t[d][i] = hashPair(t[d-1][2*i], t[d-1][2*i+1])
		}
	}
	return t
}

func (t merkleTree) branch(i int) [ProofChunkInclusionProofDepth]Root {
	var br [ProofChunkInclusionProofDepth]Root
	for d := range br {
		br[d] = t[d][(i>>d)^1]
	}
	return br
}

// ComputeProofChunksRoot is compute_proof_chunks_root.
func ComputeProofChunksRoot(proof []byte) Root {
	chunks := ComputeProofChunks(proof)
	return buildTree(&chunks)[ProofChunkInclusionProofDepth][0]
}

// ProofChunks returns the ProofChunks of proof and proof_chunks_root. The chunks share memory with proof.
func ProofChunks(proof []byte) ([TotalProofChunks]ProofChunk, Root) {
	chunks := ComputeProofChunks(proof)
	t := buildTree(&chunks)
	var out [TotalProofChunks]ProofChunk
	for i := range out {
		out[i] = ProofChunk{Index: uint8(i), Chunk: chunks[i], InclusionProof: t.branch(i)}
	}
	return out, t[ProofChunkInclusionProofDepth][0]
}

// VerifyProofChunkInclusionProof is verify_proof_chunk_inclusion_proof.
// Like is_valid_merkle_branch, it reads only the low bits of the index: the caller checks the index bound.
func VerifyProofChunkInclusionProof(c ProofChunk, root Root) bool {
	v := Root(sha256.Sum256(c.Chunk))
	for d, sib := range c.InclusionProof {
		if (c.Index>>d)&1 == 1 {
			v = hashPair(sib, v)
		} else {
			v = hashPair(v, sib)
		}
	}
	return v == root
}

// ReconstructProof concatenates the chunks. ok is false if a chunk length is not the one ComputeProofChunks gives.
// For chunks verified against proof_chunks_root, this check is equal to the root check.
func ReconstructProof(chunks *[TotalProofChunks][]byte) (proof []byte, ok bool) {
	l := 0
	for _, c := range chunks {
		l += len(c)
	}
	if l > MaxStarkProofSize {
		return nil, false
	}
	for i, c := range chunks {
		if len(c) != chunkLen(l, i) {
			return nil, false
		}
	}
	proof = make([]byte, 0, l)
	for _, c := range chunks {
		proof = append(proof, c...)
	}
	return proof, true
}

func has(b uint64, i uint8) bool {
	return b&(1<<i) != 0
}

func ones(b uint64) int {
	return bits.OnesCount64(b)
}

func forEach(b uint64, f func(i uint8)) {
	for b != 0 {
		i := uint8(bits.TrailingZeros64(b))
		b &= b - 1
		f(i)
	}
}
