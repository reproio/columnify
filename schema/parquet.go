package schema

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	parquetSchema "github.com/apache/arrow-go/v18/parquet/schema"
)

var (
	// parquetPrimitiveTypes is the set of arrow types written as parquet primitive columns.
	parquetPrimitiveTypes = map[arrow.DataType]struct{}{
		arrow.FixedWidthTypes.Boolean:  {},
		arrow.PrimitiveTypes.Int32:     {},
		arrow.PrimitiveTypes.Int64:     {},
		arrow.PrimitiveTypes.Float32:   {},
		arrow.PrimitiveTypes.Float64:   {},
		arrow.BinaryTypes.Binary:       {},
		arrow.BinaryTypes.String:       {},
		arrow.FixedWidthTypes.Date32:   {},
		arrow.FixedWidthTypes.Time32ms: {},
		arrow.FixedWidthTypes.Time64us: {},
		TimestampMillis:                {},
		TimestampMicros:                {},
	}
)

// NewParquetWriterProperties returns parquet writer properties for the intermediate schema with given options.
func NewParquetWriterProperties(s IntermediateSchema, opts ...parquet.WriterProperty) *parquet.WriterProperties {
	return parquet.NewWriterProperties(append([]parquet.WriterProperty{parquet.WithRootName(s.Name)}, opts...)...)
}

// NewParquetSchemaFromArrow converts intermediate schema to parquet schema.
func NewParquetSchemaFromArrow(s IntermediateSchema, props *parquet.WriterProperties) (*parquetSchema.Schema, error) {
	for _, f := range s.ArrowSchema.Fields() {
		if err := validateArrowFieldForParquet(f); err != nil {
			return nil, err
		}
	}

	ps, err := pqarrow.ToParquet(s.ArrowSchema, props, pqarrow.DefaultWriterProps())
	if err != nil {
		return nil, fmt.Errorf("%v: %w", err, ErrUnconvertibleSchema)
	}

	return ps, nil
}

func validateArrowFieldForParquet(f arrow.Field) error {
	if _, ok := parquetPrimitiveTypes[f.Type]; ok {
		return nil
	}

	switch t := f.Type.(type) {
	case *arrow.StructType:
		for _, child := range t.Fields() {
			if err := validateArrowFieldForParquet(child); err != nil {
				return err
			}
		}
		return nil

	case *arrow.ListType:
		return validateArrowFieldForParquet(t.ElemField())
	}

	return fmt.Errorf("unsupported arrow schema %v: %w", f, ErrUnconvertibleSchema)
}
