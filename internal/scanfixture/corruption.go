// Package scanfixture supplies paired integrity fixtures for lab tools and tests.
package scanfixture

import (
	"bytes"
	"compress/gzip"
	"strings"
)

func Gzip() []byte {
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	if _, err := writer.Write([]byte(strings.Repeat("Customer records and ordinary contract terms. ", 100))); err != nil {
		panic(err)
	}
	if err := writer.Close(); err != nil {
		panic(err)
	}
	return buffer.Bytes()
}
func CorruptedGzip() []byte {
	data := Gzip()
	// Keep the recognizable format header, but remove its required checksum trailer.
	return data[:len(data)-4]
}
