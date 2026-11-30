package columnifier

import (
	"github.com/apache/arrow-go/v18/parquet/compress"
)

type Config struct {
	Parquet Parquet
}

type Parquet struct {
	PageSize         int64
	RowGroupSize     int64
	CompressionCodec compress.Compression
}

func NewConfig(parquetPageSize, parquetRowGroupSize int64, parquetCompressionCodec string) (*Config, error) {
	var cc compress.Compression
	if err := cc.UnmarshalText([]byte(parquetCompressionCodec)); err != nil {
		return nil, err
	}
	// Reject codecs which arrow-go knows but cannot write, e.g. LZO
	if _, err := compress.GetCodec(cc); err != nil {
		return nil, err
	}

	return &Config{
		Parquet: Parquet{
			PageSize:         parquetPageSize,
			RowGroupSize:     parquetRowGroupSize,
			CompressionCodec: cc,
		},
	}, nil
}
