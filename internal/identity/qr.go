package identity

import (
	"fmt"
	"strings"
)

// RenderASCIIQR renders data as a scannable UTF-8 half-block QR code (ISO/IEC 18004, byte mode, EC Level L)
// in 100% pure Go with zero external dependencies. Supports payloads up to 271 bytes (Versions 1..10).
func RenderASCIIQR(data string) (string, error) {
	matrix, err := encodeQRMatrix([]byte(data))
	if err != nil {
		return "", err
	}
	return formatQRMatrix(matrix), nil
}

type qrVersionSpec struct {
	version        int
	size           int
	dataCodewords  int
	ecPerBlock     int
	blocksGroup1   int
	dataPerBlockG1 int
	blocksGroup2   int
	dataPerBlockG2 int
	alignCenters   []int
}

// Level-L QR code specs for Versions 1..10 (ISO/IEC 18004 Table 9 & Annex E).
var qrSpecsL = []qrVersionSpec{
	{1, 21, 19, 7, 1, 19, 0, 0, nil},
	{2, 25, 34, 10, 1, 34, 0, 0, []int{6, 18}},
	{3, 29, 55, 15, 1, 55, 0, 0, []int{6, 22}},
	{4, 33, 80, 20, 1, 80, 0, 0, []int{6, 26}},
	{5, 37, 108, 26, 1, 108, 0, 0, []int{6, 30}},
	{6, 41, 136, 18, 2, 68, 0, 0, []int{6, 34}},
	{7, 45, 156, 20, 2, 78, 0, 0, []int{6, 22, 38}},
	{8, 49, 194, 24, 2, 97, 0, 0, []int{6, 24, 42}},
	{9, 53, 232, 30, 2, 116, 0, 0, []int{6, 26, 46}},
	{10, 57, 274, 18, 2, 68, 2, 69, []int{6, 28, 50}},
}

func selectQRVersion(dataLen int) (qrVersionSpec, error) {
	for _, spec := range qrSpecsL {
		// Byte mode header: 4 mode bits + (8 or 16) count bits.
		countBits := 8
		if spec.version >= 10 {
			countBits = 16
		}
		neededBits := 4 + countBits + dataLen*8
		if neededBits <= spec.dataCodewords*8 {
			return spec, nil
		}
	}
	return qrVersionSpec{}, fmt.Errorf("qr payload length %d exceeds max capacity (271 bytes)", dataLen)
}

func encodeQRMatrix(payload []byte) ([][]bool, error) {
	spec, err := selectQRVersion(len(payload))
	if err != nil {
		return nil, err
	}

	// Build bit stream: Byte mode (0100), char count, payload bytes, terminator, byte pad, 0xEC/0x11 pad.
	var bits []byte
	appendBits := func(val, count int) {
		for i := count - 1; i >= 0; i-- {
			bits = append(bits, byte((val>>uint(i))&1))
		}
	}
	appendBits(0b0100, 4)
	if spec.version >= 10 {
		appendBits(len(payload), 16)
	} else {
		appendBits(len(payload), 8)
	}
	for _, b := range payload {
		appendBits(int(b), 8)
	}

	totalDataBits := spec.dataCodewords * 8
	termLen := totalDataBits - len(bits)
	if termLen > 4 {
		termLen = 4
	}
	appendBits(0, termLen)
	for len(bits)%8 != 0 {
		bits = append(bits, 0)
	}

	dataCW := make([]byte, 0, spec.dataCodewords)
	for i := 0; i < len(bits); i += 8 {
		var b byte
		for j := 0; j < 8; j++ {
			b = (b << 1) | bits[i+j]
		}
		dataCW = append(dataCW, b)
	}
	padBytes := [2]byte{0xEC, 0x11}
	for i := 0; len(dataCW) < spec.dataCodewords; i++ {
		dataCW = append(dataCW, padBytes[i%2])
	}

	// Split into blocks and compute Reed-Solomon EC codewords over GF(256) poly 0x11D.
	var dataBlocks [][]byte
	var ecBlocks [][]byte
	offset := 0
	for b := 0; b < spec.blocksGroup1; b++ {
		blk := dataCW[offset : offset+spec.dataPerBlockG1]
		offset += spec.dataPerBlockG1
		dataBlocks = append(dataBlocks, blk)
		ecBlocks = append(ecBlocks, qrReedSolomon(blk, spec.ecPerBlock))
	}
	for b := 0; b < spec.blocksGroup2; b++ {
		blk := dataCW[offset : offset+spec.dataPerBlockG2]
		offset += spec.dataPerBlockG2
		dataBlocks = append(dataBlocks, blk)
		ecBlocks = append(ecBlocks, qrReedSolomon(blk, spec.ecPerBlock))
	}

	// Interleave data codewords, then EC codewords.
	maxDataLen := spec.dataPerBlockG1
	if spec.dataPerBlockG2 > maxDataLen {
		maxDataLen = spec.dataPerBlockG2
	}
	var interleaved []byte
	for i := 0; i < maxDataLen; i++ {
		for _, blk := range dataBlocks {
			if i < len(blk) {
				interleaved = append(interleaved, blk[i])
			}
		}
	}
	for i := 0; i < spec.ecPerBlock; i++ {
		for _, ec := range ecBlocks {
			interleaved = append(interleaved, ec[i])
		}
	}

	size := spec.size
	modules := make([][]bool, size)
	isFunc := make([][]bool, size)
	for y := 0; y < size; y++ {
		modules[y] = make([]bool, size)
		isFunc[y] = make([]bool, size)
	}
	setFunc := func(x, y int, black bool) {
		if x >= 0 && x < size && y >= 0 && y < size {
			modules[y][x] = black
			isFunc[y][x] = true
		}
	}

	// Finder patterns + separators.
	drawFinder := func(cx, cy int) {
		for dy := -4; dy <= 4; dy++ {
			for dx := -4; dx <= 4; dx++ {
				dist := max(absInt(dx), absInt(dy))
				black := dist != 2 && dist != 4
				setFunc(cx+dx, cy+dy, black)
			}
		}
	}
	drawFinder(3, 3)
	drawFinder(size-4, 3)
	drawFinder(3, size-4)

	// Timing patterns.
	for i := 8; i < size-8; i++ {
		setFunc(i, 6, i%2 == 0)
		setFunc(6, i, i%2 == 0)
	}

	// Alignment patterns.
	for i, cy := range spec.alignCenters {
		for j, cx := range spec.alignCenters {
			if (i == 0 && j == 0) || (i == 0 && j == len(spec.alignCenters)-1) || (i == len(spec.alignCenters)-1 && j == 0) {
				continue
			}
			for dy := -2; dy <= 2; dy++ {
				for dx := -2; dx <= 2; dx++ {
					dist := max(absInt(dx), absInt(dy))
					setFunc(cx+dx, cy+dy, dist != 1)
				}
			}
		}
	}

	// Reserve format info areas and dark module.
	for i := 0; i <= 8; i++ {
		if i != 6 {
			setFunc(8, i, false)
			setFunc(i, 8, false)
		}
	}
	for i := 0; i < 8; i++ {
		setFunc(size-1-i, 8, false)
		setFunc(8, size-1-i, false)
	}
	setFunc(8, size-8, true) // Dark module

	// Version info for versions >= 7.
	if spec.version >= 7 {
		rem := spec.version
		for i := 0; i < 12; i++ {
			rem = (rem << 1) ^ ((rem >> 11) * 0x1F25)
		}
		vBits := (spec.version << 12) | rem
		for i := 0; i < 18; i++ {
			bit := ((vBits >> uint(i)) & 1) != 0
			a := size - 11 + i%3
			b := i / 3
			setFunc(a, b, bit)
			setFunc(b, a, bit)
		}
	}

	// Place interleaved data bits in standard zigzag order, applying Mask 0 ((x+y)%2 == 0).
	bitIdx := 0
	totalBits := len(interleaved) * 8
	for right := size - 1; right >= 1; right -= 2 {
		if right == 6 {
			right = 5
		}
		upward := ((right + 1) & 2) == 0
		for vert := 0; vert < size; vert++ {
			y := vert
			if upward {
				y = size - 1 - vert
			}
			for j := 0; j < 2; j++ {
				x := right - j
				if isFunc[y][x] {
					continue
				}
				var bit bool
				if bitIdx < totalBits {
					bit = ((interleaved[bitIdx/8] >> uint(7-(bitIdx%8))) & 1) != 0
					bitIdx++
				}
				if (x+y)%2 == 0 {
					bit = !bit
				}
				modules[y][x] = bit
			}
		}
	}

	// Write format bits for Level L (01) + Mask 0 (000) => data = 0b01000 = 8.
	fmtData := (0b01 << 3) | 0b000
	rem := fmtData
	for i := 0; i < 10; i++ {
		rem = (rem << 1) ^ ((rem >> 9) * 0x537)
	}
	fmtBits := ((fmtData << 10) | rem) ^ 0x5412

	for i := 0; i <= 5; i++ {
		modules[i][8] = ((fmtBits >> uint(i)) & 1) != 0
	}
	modules[7][8] = ((fmtBits >> 6) & 1) != 0
	modules[8][8] = ((fmtBits >> 7) & 1) != 0
	modules[8][7] = ((fmtBits >> 8) & 1) != 0
	for i := 9; i < 15; i++ {
		modules[8][14-i] = ((fmtBits >> uint(i)) & 1) != 0
	}
	for i := 0; i < 8; i++ {
		modules[8][size-1-i] = ((fmtBits >> uint(i)) & 1) != 0
	}
	for i := 8; i < 15; i++ {
		modules[size-15+i][8] = ((fmtBits >> uint(i)) & 1) != 0
	}

	return modules, nil
}

func qrGFMul(a, b byte) byte {
	var p byte
	for i := 0; i < 8; i++ {
		if (b & 1) != 0 {
			p ^= a
		}
		hi := (a & 0x80) != 0
		a <<= 1
		if hi {
			a ^= 0x1D // QR GF(256) polynomial 0x11D
		}
		b >>= 1
	}
	return p
}

func qrReedSolomon(data []byte, degree int) []byte {
	gen := make([]byte, degree+1)
	gen[degree] = 1
	var root byte = 1
	for i := 0; i < degree; i++ {
		for j := 0; j < degree; j++ {
			gen[j] = qrGFMul(gen[j], root) ^ gen[j+1]
		}
		gen[degree] = qrGFMul(gen[degree], root)
		root = qrGFMul(root, 0x02)
	}
	rem := make([]byte, degree)
	for _, b := range data {
		factor := b ^ rem[0]
		copy(rem, rem[1:])
		rem[degree-1] = 0
		for j := 0; j < degree; j++ {
			rem[j] ^= qrGFMul(gen[j+1], factor)
		}
	}
	return rem
}

func formatQRMatrix(modules [][]bool) string {
	const quiet = 2
	n := len(modules)
	total := n + 2*quiet
	at := func(x, y int) bool {
		mx, my := x-quiet, y-quiet
		if mx < 0 || my < 0 || mx >= n || my >= n {
			return false
		}
		return modules[my][mx]
	}

	var sb strings.Builder
	for y := 0; y < total; y += 2 {
		for x := 0; x < total; x++ {
			top := at(x, y)
			bot := false
			if y+1 < total {
				bot = at(x, y+1)
			}
			switch {
			case top && bot:
				sb.WriteRune('█')
			case top && !bot:
				sb.WriteRune('▀')
			case !top && bot:
				sb.WriteRune('▄')
			default:
				sb.WriteRune(' ')
			}
		}
		if y+2 < total {
			sb.WriteByte('\n')
		}
	}
	return sb.String()
}

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}
