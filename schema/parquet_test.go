package schema

import (
	"errors"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	parquetSchema "github.com/apache/arrow-go/v18/parquet/schema"
)

func TestNewParquetSchemaFromArrow(t *testing.T) {
	cases := []struct {
		intermediate *IntermediateSchema
		expected     string
		err          error
	}{
		// primitive types
		{
			intermediate: NewIntermediateSchema(
				arrow.NewSchema(
					[]arrow.Field{
						{Name: "boolean", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
						{Name: "int", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
						{Name: "long", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
						{Name: "float", Type: arrow.PrimitiveTypes.Float32, Nullable: false},
						{Name: "double", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
						{Name: "bytes", Type: arrow.BinaryTypes.Binary, Nullable: true},
						{Name: "string", Type: arrow.BinaryTypes.String, Nullable: true},
					}, nil),
				"primitives"),
			expected: `
repeated group field_id=-1 primitives {
  required boolean field_id=-1 boolean;
  required int32 field_id=-1 int (Int(bitWidth=32, isSigned=true));
  required int64 field_id=-1 long (Int(bitWidth=64, isSigned=true));
  required float field_id=-1 float;
  required double field_id=-1 double;
  optional byte_array field_id=-1 bytes;
  optional byte_array field_id=-1 string (String);
}
`,
			err: nil,
		},

		// logical types
		{
			intermediate: NewIntermediateSchema(
				arrow.NewSchema(
					[]arrow.Field{
						{Name: "date", Type: arrow.FixedWidthTypes.Date32, Nullable: false},
						{Name: "timemillis", Type: arrow.FixedWidthTypes.Time32ms, Nullable: false},
						{Name: "timemicros", Type: arrow.FixedWidthTypes.Time64us, Nullable: false},
						{Name: "timestampmillis", Type: TimestampMillis, Nullable: false},
						{Name: "timestampmicros", Type: TimestampMicros, Nullable: false},
					}, nil),
				"logicals"),
			expected: `
repeated group field_id=-1 logicals {
  required int32 field_id=-1 date (Date);
  required int32 field_id=-1 timemillis (Time(isAdjustedToUTC=false, timeUnit=milliseconds));
  required int64 field_id=-1 timemicros (Time(isAdjustedToUTC=false, timeUnit=microseconds));
  required int64 field_id=-1 timestampmillis (Timestamp(isAdjustedToUTC=false, timeUnit=milliseconds, is_from_converted_type=false, force_set_converted_type=true));
  required int64 field_id=-1 timestampmicros (Timestamp(isAdjustedToUTC=false, timeUnit=microseconds, is_from_converted_type=false, force_set_converted_type=true));
}
`,
			err: nil,
		},

		// nested types
		{
			intermediate: NewIntermediateSchema(
				arrow.NewSchema(
					[]arrow.Field{
						{Name: "boolean", Type: arrow.FixedWidthTypes.Boolean, Nullable: false},
						{
							Name: "record",
							Type: arrow.StructOf(
								arrow.Field{Name: "int", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
								arrow.Field{Name: "string", Type: arrow.BinaryTypes.String, Nullable: true},
							),
							Nullable: true,
						},
					}, nil),
				"nested"),
			expected: `
repeated group field_id=-1 nested {
  required boolean field_id=-1 boolean;
  optional group field_id=-1 record {
    required int32 field_id=-1 int (Int(bitWidth=32, isSigned=true));
    optional byte_array field_id=-1 string (String);
  }
}
`,
			err: nil,
		},

		// array
		{
			intermediate: NewIntermediateSchema(
				arrow.NewSchema(
					[]arrow.Field{
						{Name: "ints", Type: arrow.ListOfNonNullable(arrow.PrimitiveTypes.Int64), Nullable: false},
						{
							Name: "records",
							Type: arrow.ListOfNonNullable(arrow.StructOf(
								arrow.Field{Name: "string", Type: arrow.BinaryTypes.String, Nullable: false},
							)),
							Nullable: true,
						},
					}, nil),
				"array"),
			expected: `
repeated group field_id=-1 array {
  required group field_id=-1 ints (List) {
    repeated group field_id=-1 list {
      required int64 field_id=-1 element (Int(bitWidth=64, isSigned=true));
    }
  }
  optional group field_id=-1 records (List) {
    repeated group field_id=-1 list {
      required group field_id=-1 element {
        required byte_array field_id=-1 string (String);
      }
    }
  }
}
`,
			err: nil,
		},

		// unsupported type
		{
			intermediate: NewIntermediateSchema(
				arrow.NewSchema(
					[]arrow.Field{
						{Name: "duration", Type: arrow.FixedWidthTypes.Duration_ms, Nullable: false},
					}, nil),
				"unsupported"),
			expected: "",
			err:      ErrUnconvertibleSchema,
		},

		// unsupported type in nested list
		{
			intermediate: NewIntermediateSchema(
				arrow.NewSchema(
					[]arrow.Field{
						{
							Name:     "durations",
							Type:     arrow.ListOfNonNullable(arrow.StructOf(arrow.Field{Name: "duration", Type: arrow.FixedWidthTypes.Duration_ms})),
							Nullable: false,
						},
					}, nil),
				"unsupported"),
			expected: "",
			err:      ErrUnconvertibleSchema,
		},
	}

	for _, c := range cases {
		actual, err := NewParquetSchemaFromArrow(*c.intermediate, NewParquetWriterProperties(*c.intermediate))

		if !errors.Is(err, c.err) {
			t.Errorf("expected: %v, but actual: %v\n", c.err, err)
		}
		if err != nil {
			continue
		}

		var b strings.Builder
		parquetSchema.PrintSchema(actual.Root(), &b, 2)
		if b.String() != strings.TrimPrefix(c.expected, "\n") {
			t.Errorf("expected: %v, but actual: %v\n", c.expected, b.String())
		}
	}
}
