package wire

// BitAt reports whether bit i is set, with the lowest bit first.
func BitAt(data []byte, i int) bool { return data[i/8]>>(i%8)&1 == 1 }

// ReadBits reads n <= 64 bits at bit offset off, lowest bit first.
func ReadBits(data []byte, off, n int) uint64 {
	var value uint64
	for got := 0; got < n; {
		at := off + got
		shift := at % 8
		take := min(8-shift, n-got)
		value |= uint64(data[at/8]>>shift&(1<<take-1)) << got
		got += take
	}
	return value
}

// WriteBits ORs the low n <= 64 bits of value into data at bit offset off.
func WriteBits(data []byte, off, n int, value uint64) {
	for put := 0; put < n; {
		at := off + put
		shift := at % 8
		take := min(8-shift, n-put)
		data[at/8] |= byte(value>>put&(1<<take-1)) << shift
		put += take
	}
}

// ValidArrayPadding checks the byte length and unused high bits of a packed array.
func ValidArrayPadding(data []byte, bits uint64) bool {
	return uint64(len(data)) == (bits+7)/8 && (bits%8 == 0 || data[len(data)-1]>>(bits%8) == 0)
}
