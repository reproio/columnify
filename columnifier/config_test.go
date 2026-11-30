package columnifier

import (
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/compress"
)

func TestNewConfig(t *testing.T) {
	cases := []struct {
		parquetPageSize         int64
		parquetRowGroupSize     int64
		parquetCompressionCodec string
		expected                *Config
		isErr                   bool
	}{
		{
			parquetPageSize:         8 * 1024,
			parquetRowGroupSize:     128 * 1024 * 1024,
			parquetCompressionCodec: "SNAPPY",
			expected: &Config{
				Parquet: Parquet{
					PageSize:         8 * 1024,
					RowGroupSize:     128 * 1024 * 1024,
					CompressionCodec: compress.Codecs.Snappy,
				},
			},
			isErr: false,
		},

		// LZO is a valid parquet codec name, but arrow-go cannot write it
		{
			parquetPageSize:         8 * 1024,
			parquetRowGroupSize:     128 * 1024 * 1024,
			parquetCompressionCodec: "LZO",
			expected:                nil,
			isErr:                   true,
		},

		{
			parquetPageSize:         8 * 1024,
			parquetRowGroupSize:     128 * 1024 * 1024,
			parquetCompressionCodec: "INVALID",
			expected:                nil,
			isErr:                   true,
		},
	}

	for _, c := range cases {
		actual, err := NewConfig(c.parquetPageSize, c.parquetRowGroupSize, c.parquetCompressionCodec)

		if err != nil != c.isErr {
			t.Errorf("expected %v, but actual %v", c.isErr, err)
		}

		if !reflect.DeepEqual(actual, c.expected) {
			t.Errorf("expected %v, but actual %v", c.expected, actual)
		}
	}
}
