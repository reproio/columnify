package columnifier

import (
	"errors"
	"io"
	"os"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/reproio/columnify/record"
	"github.com/reproio/columnify/schema"
)

var (
	ErrFailedColumnifier = errors.New("columnifier has failed by a previous error")
)

// recordBatchSize is the number of rows buffered in arrow builders before they are written to the parquet writer.
const recordBatchSize = 1024

// Columnifier is a parquet specific Columninifier implementation.
type parquetColumnifier struct {
	w            *pqarrow.FileWriter
	b            *array.RecordBuilder
	schema       *schema.IntermediateSchema
	rt           string
	rowGroupSize int64
	// bufferedRows is the number of rows appended to the builder and not written yet.
	bufferedRows int
	// rowGroupBytes is the size of arrow buffers written to the current row group.
	rowGroupBytes int64
	// failed is set when a row is partially appended to the builder, so the buffered rows must not be written.
	failed bool
}

// NewParquetColumnifier creates a new parquetColumnifier.
func NewParquetColumnifier(st string, sf string, rt string, output string, config Config) (*parquetColumnifier, error) {
	schemaContent, err := os.ReadFile(sf)
	if err != nil {
		return nil, err
	}

	intermediateSchema, err := schema.GetSchema(schemaContent, st)
	if err != nil {
		return nil, err
	}

	props := schema.NewParquetWriterProperties(
		*intermediateSchema,
		parquet.WithDataPageSize(config.Parquet.PageSize),
		parquet.WithCompression(config.Parquet.CompressionCodec),
	)
	if _, err := schema.NewParquetSchemaFromArrow(*intermediateSchema, props); err != nil {
		return nil, err
	}

	fw := os.Stdout
	if output != "" {
		fw, err = os.Create(output)
		if err != nil {
			return nil, err
		}
	}

	// FileWriter closes fw on Close
	w, err := pqarrow.NewFileWriter(intermediateSchema.ArrowSchema, fw, props, pqarrow.DefaultWriterProps())
	if err != nil {
		if output != "" {
			_ = fw.Close()
		}
		return nil, err
	}

	return &parquetColumnifier{
		w:            w,
		b:            array.NewRecordBuilder(memory.DefaultAllocator, intermediateSchema.ArrowSchema),
		schema:       intermediateSchema,
		rt:           rt,
		rowGroupSize: config.Parquet.RowGroupSize,
	}, nil
}

// Write reads, converts input binary data and write it to buffer.
func (c *parquetColumnifier) WriteFromReader(reader io.Reader) (int, error) {
	if c.failed {
		return -1, ErrFailedColumnifier
	}

	decoder, err := record.NewJsonStringConverter(reader, c.schema, c.rt)
	if err != nil {
		return -1, err
	}

	var size int64
	for {
		var v string
		err = decoder.Convert(&v)
		if err != nil {
			if err == io.EOF {
				break
			} else {
				return -1, err
			}
		}

		if err := appendJSONRecord(c.b, v); err != nil {
			c.failed = true
			return -1, err
		}
		c.bufferedRows++

		if c.bufferedRows >= recordBatchSize {
			n, err := c.flush()
			if err != nil {
				return -1, err
			}
			size += n
		}
	}
	n, err := c.flush()
	if err != nil {
		return -1, err
	}
	size += n

	return int(size), nil
}

// flush writes rows buffered in the builder to the current row group and returns the size of written arrow buffers.
// It starts a new row group before writing when the current one has reached the row group size,
// so that no empty row group is left at the end.
// The size is measured before parquet encoding, because dictionary encoded pages are not counted
// in the bytes written to the row group until it is closed.
func (c *parquetColumnifier) flush() (int64, error) {
	if c.bufferedRows == 0 {
		return 0, nil
	}

	rec := c.b.NewRecordBatch()
	defer rec.Release()
	c.bufferedRows = 0

	if c.rowGroupBytes >= c.rowGroupSize {
		if err := c.w.NewBufferedRowGroupChecked(); err != nil {
			return 0, err
		}
		c.rowGroupBytes = 0
	}

	if err := c.w.WriteBuffered(rec); err != nil {
		return 0, err
	}

	var size int64
	for _, col := range rec.Columns() {
		size += arrayDataSize(col.Data())
	}
	c.rowGroupBytes += size

	return size, nil
}

// arrayDataSize returns the total length of buffers in the array data and its children.
func arrayDataSize(d arrow.ArrayData) int64 {
	var size int64
	for _, b := range d.Buffers() {
		if b != nil {
			size += int64(b.Len())
		}
	}
	for _, child := range d.Children() {
		size += arrayDataSize(child)
	}
	return size
}

// writeFromFile reads, converts an input binary file.
func (c *parquetColumnifier) writeFromFile(path string) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return -1, err
	}
	defer f.Close()

	n, err := c.WriteFromReader(f)
	if err != nil {
		return -1, err
	}

	return n, nil
}

// WriteFromFiles reads, converts input binary files.
func (c *parquetColumnifier) WriteFromFiles(paths []string) (int, error) {
	var size int
	for _, p := range paths {
		n, err := c.writeFromFile(p)
		if err != nil {
			return -1, err
		}
		size += n
	}
	return size, nil
}

// Close stops writing parquet files ant finalize this conversion.
func (c *parquetColumnifier) Close() error {
	defer c.b.Release()

	var err error
	if !c.failed {
		_, err = c.flush()
	}

	if cerr := c.w.Close(); err == nil {
		err = cerr
	}

	return err
}
