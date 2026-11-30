package columnifier

import (
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/reproio/columnify/record"
	"github.com/reproio/columnify/schema"
)

var defaultConfig = Config{
	Parquet: Parquet{
		PageSize:         8 * 1024,
		RowGroupSize:     128 * 1024 * 1024,
		CompressionCodec: compress.Codecs.Snappy,
	},
}

// readParquetAsJSON reads a parquet file and returns its rows as JSON lines.
func readParquetAsJSON(t *testing.T, path string) string {
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	tbl, err := pqarrow.ReadTable(context.Background(), f, nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()

	tr := array.NewTableReader(tbl, -1)
	defer tr.Release()

	var b bytes.Buffer
	for tr.Next() {
		if err := array.RecordToJSON(tr.RecordBatch(), &b); err != nil {
			t.Fatal(err)
		}
	}

	return b.String()
}

func assertWrittenParquet(t *testing.T, expectedPath, actualPath string) {
	expected := readParquetAsJSON(t, expectedPath)
	actual := readParquetAsJSON(t, actualPath)

	if actual != expected {
		t.Errorf("%s: expected %v, but actual %v", expectedPath, expected, actual)
	}
}

func TestNewParquetColumnifier(t *testing.T) {

	cases := []struct {
		st     string
		sf     string
		rt     string
		output string
		config Config
		isErr  bool
	}{
		// Inalid schema type
		{
			st:     "unknown",
			sf:     "testdata/schema/primitives.avsc",
			rt:     record.RecordTypeJsonl,
			output: "",
			config: Config{},
			isErr:  true,
		},

		// Invalid schema file
		{
			st:     schema.SchemaTypeAvro,
			sf:     "/tmp/nonexistence/invalid.schema",
			rt:     record.RecordTypeJsonl,
			output: "",
			config: Config{},
			isErr:  true,
		},

		// Invalid output
		{
			st:     schema.SchemaTypeAvro,
			sf:     "testdata/schema/primitives.avsc",
			rt:     record.RecordTypeJsonl,
			output: "/tmp/nonexistence/invalid.record",
			config: Config{},
			isErr:  true,
		},

		// Valid
		{
			st:     schema.SchemaTypeAvro,
			sf:     "testdata/schema/primitives.avsc",
			rt:     record.RecordTypeJsonl,
			output: "",
			config: Config{},
			isErr:  false,
		},
	}

	for _, c := range cases {
		_, err := NewParquetColumnifier(c.st, c.sf, c.rt, c.output, c.config)

		if err != nil != c.isErr {
			t.Errorf("expected %v, but actual %v", c.isErr, err)
		}
	}
}

func TestWriteClose(t *testing.T) {
	cases := []struct {
		st       string
		sf       string
		rt       string
		input    string
		expected string
	}{
		// primitives; Avro schema, Avro record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/primitives.avsc",
			rt:       record.RecordTypeAvro,
			input:    "testdata/record/primitives.avro",
			expected: "testdata/parquet/primitives_with_bytes.parquet",
		},
		// primitives; Avro schema, CSV record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/primitives.avsc",
			rt:       record.RecordTypeCsv,
			input:    "testdata/record/primitives.csv",
			expected: "testdata/parquet/primitives.parquet",
		},
		// primitives; Avro schema, JSONL record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/primitives.avsc",
			rt:       record.RecordTypeJsonl,
			input:    "testdata/record/primitives.jsonl",
			expected: "testdata/parquet/primitives.parquet",
		},
		// primitives; Avro schema, LTSV record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/primitives.avsc",
			rt:       record.RecordTypeLtsv,
			input:    "testdata/record/primitives.ltsv",
			expected: "testdata/parquet/primitives.parquet",
		},
		// primitives; Avro schema, MessagePack record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/primitives.avsc",
			rt:       record.RecordTypeMsgpack,
			input:    "testdata/record/primitives.msgpack",
			expected: "testdata/parquet/primitives.parquet",
		},
		// primitives; Avro schema, TSV record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/primitives.avsc",
			rt:       record.RecordTypeTsv,
			input:    "testdata/record/primitives.tsv",
			expected: "testdata/parquet/primitives.parquet",
		},
		// nullables; Avro schema, Avro record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/nullables.avsc",
			rt:       record.RecordTypeAvro,
			input:    "testdata/record/nullables.avro",
			expected: "testdata/parquet/nullables_with_bytes.parquet",
		},
		// nullables; Avro schema, JSONL record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/nullables.avsc",
			rt:       record.RecordTypeJsonl,
			input:    "testdata/record/nullables.jsonl",
			expected: "testdata/parquet/nullables.parquet",
		},
		// nullables; Avro schema, MessagePack record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/nullables.avsc",
			rt:       record.RecordTypeMsgpack,
			input:    "testdata/record/nullables.msgpack",
			expected: "testdata/parquet/nullables.parquet",
		},
		// TODO logicals; Avro schema, Avro record
		// logicals; Avro schema, CSV record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/logicals.avsc",
			rt:       record.RecordTypeCsv,
			input:    "testdata/record/logicals.csv",
			expected: "testdata/parquet/logicals.parquet",
		},
		// logicals; Avro schema, JSONL record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/logicals.avsc",
			rt:       record.RecordTypeJsonl,
			input:    "testdata/record/logicals.jsonl",
			expected: "testdata/parquet/logicals.parquet",
		},
		// logicals; Avro schema, LTSV record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/logicals.avsc",
			rt:       record.RecordTypeLtsv,
			input:    "testdata/record/logicals.ltsv",
			expected: "testdata/parquet/logicals.parquet",
		},
		// logicals; Avro schema, MessagePack record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/logicals.avsc",
			rt:       record.RecordTypeMsgpack,
			input:    "testdata/record/logicals.msgpack",
			expected: "testdata/parquet/logicals.parquet",
		},
		// logicals; Avro schema, TSV record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/logicals.avsc",
			rt:       record.RecordTypeTsv,
			input:    "testdata/record/logicals.tsv",
			expected: "testdata/parquet/logicals.parquet",
		},
		// nested; Avro schema, Avro record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/nested.avsc",
			rt:       record.RecordTypeAvro,
			input:    "testdata/record/nested.avro",
			expected: "testdata/parquet/nested_with_bytes.parquet",
		},
		// nested; Avro schema, JSONL record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/nested.avsc",
			rt:       record.RecordTypeJsonl,
			input:    "testdata/record/nested.jsonl",
			expected: "testdata/parquet/nested.parquet",
		},
		// nested; Avro schema, MessagePack record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/nested.avsc",
			rt:       record.RecordTypeMsgpack,
			input:    "testdata/record/nested.msgpack",
			expected: "testdata/parquet/nested.parquet",
		},
		// array; Avro schema, Avro record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/array.avsc",
			rt:       record.RecordTypeAvro,
			input:    "testdata/record/array.avro",
			expected: "testdata/parquet/array_with_bytes.parquet",
		},
		// array; Avro schema, JSONL record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/array.avsc",
			rt:       record.RecordTypeJsonl,
			input:    "testdata/record/array.jsonl",
			expected: "testdata/parquet/array.parquet",
		},
		// array; Avro schema, MessagePack record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/array.avsc",
			rt:       record.RecordTypeMsgpack,
			input:    "testdata/record/array.msgpack",
			expected: "testdata/parquet/array.parquet",
		},
		// nullable/complex; Avro schema, Avro record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/nullable_complex.avsc",
			rt:       record.RecordTypeAvro,
			input:    "testdata/record/nullable_complex.avro",
			expected: "testdata/parquet/nullable_complex_with_bytes.parquet",
		},
		// nullable/complex; Avro schema, JSONL record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/nullable_complex.avsc",
			rt:       record.RecordTypeJsonl,
			input:    "testdata/record/nullable_complex.jsonl",
			expected: "testdata/parquet/nullable_complex.parquet",
		},
		// nullable/complex; Avro schema, MessagePack record
		{
			st:       schema.SchemaTypeAvro,
			sf:       "testdata/schema/nullable_complex.avsc",
			rt:       record.RecordTypeMsgpack,
			input:    "testdata/record/nullable_complex.msgpack",
			expected: "testdata/parquet/nullable_complex.parquet",
		},

		// primitives; BigQuery schema, Avro record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/primitives.bq.json",
			rt:       record.RecordTypeAvro,
			input:    "testdata/record/primitives.avro",
			expected: "testdata/parquet/primitives_with_bytes.parquet",
		},
		// primitives; BigQuery schema, CSV record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/primitives.bq.json",
			rt:       record.RecordTypeCsv,
			input:    "testdata/record/primitives.csv",
			expected: "testdata/parquet/primitives.parquet",
		},
		// primitives; BigQuery schema, JSONL record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/primitives.bq.json",
			rt:       record.RecordTypeJsonl,
			input:    "testdata/record/primitives.jsonl",
			expected: "testdata/parquet/primitives.parquet",
		},
		// primitives; BigQuery schema, LTSV record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/primitives.bq.json",
			rt:       record.RecordTypeLtsv,
			input:    "testdata/record/primitives.ltsv",
			expected: "testdata/parquet/primitives.parquet",
		},
		// primitives; BigQuery schema, MessagePack record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/primitives.bq.json",
			rt:       record.RecordTypeMsgpack,
			input:    "testdata/record/primitives.msgpack",
			expected: "testdata/parquet/primitives.parquet",
		},
		// primitives; BigQuery schema, TSV record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/primitives.bq.json",
			rt:       record.RecordTypeTsv,
			input:    "testdata/record/primitives.tsv",
			expected: "testdata/parquet/primitives.parquet",
		},
		// nullables; Avro schema, Avro record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/nullables.bq.json",
			rt:       record.RecordTypeAvro,
			input:    "testdata/record/nullables.avro",
			expected: "testdata/parquet/nullables_with_bytes.parquet",
		},
		// nullables; BigQuery schema, JSONL record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/nullables.bq.json",
			rt:       record.RecordTypeJsonl,
			input:    "testdata/record/nullables.jsonl",
			expected: "testdata/parquet/nullables.parquet",
		},
		// nullables; BigQuery schema, MessagePack record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/nullables.bq.json",
			rt:       record.RecordTypeMsgpack,
			input:    "testdata/record/nullables.msgpack",
			expected: "testdata/parquet/nullables.parquet",
		},
		// nested; BigQuery schema, Avro record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/nested.bq.json",
			rt:       record.RecordTypeAvro,
			input:    "testdata/record/nested.avro",
			expected: "testdata/parquet/nested_with_bytes.parquet",
		},
		// nested; BigQuery schema, JSONL record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/nested.bq.json",
			rt:       record.RecordTypeJsonl,
			input:    "testdata/record/nested.jsonl",
			expected: "testdata/parquet/nested.parquet",
		},
		// nested; BigQuery schema, MessagePack record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/nested.bq.json",
			rt:       record.RecordTypeMsgpack,
			input:    "testdata/record/nested.msgpack",
			expected: "testdata/parquet/nested.parquet",
		},
		// array; BigQuery schema, Avro record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/array.bq.json",
			rt:       record.RecordTypeAvro,
			input:    "testdata/record/array.avro",
			expected: "testdata/parquet/array_with_bytes.parquet",
		},
		// array; BigQuery schema, JSONL record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/array.bq.json",
			rt:       record.RecordTypeJsonl,
			input:    "testdata/record/array.jsonl",
			expected: "testdata/parquet/array.parquet",
		},
		// array; BigQuery schema, MessagePack record
		{
			st:       schema.SchemaTypeBigquery,
			sf:       "testdata/schema/array.bq.json",
			rt:       record.RecordTypeMsgpack,
			input:    "testdata/record/array.msgpack",
			expected: "testdata/parquet/array.parquet",
		},
	}

	for _, c := range cases {
		out, err := os.CreateTemp("", "out.parquet")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = os.Remove(out.Name())
		})

		columnifier, err := NewParquetColumnifier(c.st, c.sf, c.rt, out.Name(), defaultConfig)
		if err != nil {
			t.Fatal(err)
		}

		// Check whether writing succeeds
		_, err = columnifier.WriteFromFiles([]string{c.input})
		if err == nil {
			err = columnifier.Close()
		}
		if err != nil {
			t.Errorf("expected success, but actual %v", err)
		}

		// Check written file
		assertWrittenParquet(t, c.expected, out.Name())
	}
}

func TestWriteClose_RowGroupSize(t *testing.T) {
	cases := []struct {
		rowGroupSize int64
		inputs       []string
		expected     []int64
	}{
		// all rows in a row group
		{
			rowGroupSize: 128 * 1024 * 1024,
			inputs:       []string{"testdata/record/primitives.jsonl", "testdata/record/primitives.jsonl"},
			expected:     []int64{4},
		},
		// a row group per write; no empty row group at the end
		{
			rowGroupSize: 1,
			inputs:       []string{"testdata/record/primitives.jsonl", "testdata/record/primitives.jsonl"},
			expected:     []int64{2, 2},
		},
	}

	for _, c := range cases {
		out, err := os.CreateTemp("", "out.parquet")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = os.Remove(out.Name())
		})

		config := defaultConfig
		config.Parquet.RowGroupSize = c.rowGroupSize
		columnifier, err := NewParquetColumnifier(schema.SchemaTypeAvro, "testdata/schema/primitives.avsc", record.RecordTypeJsonl, out.Name(), config)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := columnifier.WriteFromFiles(c.inputs); err != nil {
			t.Fatal(err)
		}
		if err := columnifier.Close(); err != nil {
			t.Fatal(err)
		}

		r, err := file.OpenParquetFile(out.Name(), false)
		if err != nil {
			t.Fatal(err)
		}
		actual := make([]int64, 0, r.NumRowGroups())
		for i := 0; i < r.NumRowGroups(); i++ {
			actual = append(actual, r.RowGroup(i).NumRows())
		}
		_ = r.Close()

		if !reflect.DeepEqual(actual, c.expected) {
			t.Errorf("row group size %d: expected %v, but actual %v", c.rowGroupSize, c.expected, actual)
		}
	}
}

func TestWriteFromReader_AfterFailure(t *testing.T) {
	out, err := os.CreateTemp("", "out.parquet")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Remove(out.Name())
	})

	columnifier, err := NewParquetColumnifier(schema.SchemaTypeAvro, "testdata/schema/primitives.avsc", record.RecordTypeJsonl, out.Name(), defaultConfig)
	if err != nil {
		t.Fatal(err)
	}

	// The string field fails after the preceding fields are appended
	invalid := `{"boolean": true, "int": 1, "long": 1, "float": 1, "double": 1, "bytes": "b", "string": {"a": 1}}` + "\n"
	if _, err := columnifier.WriteFromReader(strings.NewReader(invalid)); err == nil {
		t.Errorf("expected error occurs, but actual it's nil")
	}

	valid := `{"boolean": true, "int": 1, "long": 1, "float": 1, "double": 1, "bytes": "b", "string": "s"}` + "\n"
	if _, err := columnifier.WriteFromReader(strings.NewReader(valid)); !errors.Is(err, ErrFailedColumnifier) {
		t.Errorf("expected %v, but actual %v", ErrFailedColumnifier, err)
	}

	if err := columnifier.Close(); err != nil {
		t.Errorf("expected success, but actual %v", err)
	}
}

func TestWriteClose_Errors(t *testing.T) {
	cases := []struct {
		st    string
		sf    string
		rt    string
		input string
	}{
		// Invalid record type
		{
			st:    schema.SchemaTypeAvro,
			sf:    "testdata/schema/primitives.avsc",
			rt:    "unknown",
			input: "testdata/record/primitives.jsonl",
		},

		// Mismatch schema & record
		{
			st:    schema.SchemaTypeAvro,
			sf:    "testdata/schema/mismatch.avsc",
			rt:    record.RecordTypeJsonl,
			input: "testdata/record/primitives.jsonl",
		},
	}

	for _, c := range cases {
		out, err := os.CreateTemp("", "out.parquet")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = os.Remove(out.Name())
		})

		columnifier, err := NewParquetColumnifier(c.st, c.sf, c.rt, out.Name(), defaultConfig)
		if err != nil {
			t.Fatal(err)
		}

		_, err = columnifier.WriteFromFiles([]string{c.input})
		if err == nil {
			err = columnifier.Close()
		}

		if err == nil {
			t.Errorf("expected error occurs, but actual it's nil")
		}
	}
}
