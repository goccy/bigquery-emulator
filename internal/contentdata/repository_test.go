package contentdata

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/goccy/bigquery-emulator/types"
	bigqueryv2 "google.golang.org/api/bigquery/v2"
)

func TestValidateIdent(t *testing.T) {
	valid := []string{
		"my_table",
		"Dataset123",
		"project-id",
		"name with spaces",
		"日本語テーブル",
		"",
	}
	for _, id := range valid {
		if err := validateIdent("table", id); err != nil {
			t.Errorf("validateIdent(%q) returned error, want nil: %v", id, err)
		}
	}

	invalid := []string{
		"tbl`",
		"`; DROP TABLE x; --",
		"tbl\\",
		"a\\`; DROP TABLE victim; --",
	}
	for _, id := range invalid {
		if err := validateIdent("table", id); err == nil {
			t.Errorf("validateIdent(%q) returned nil, want error", id)
		}
	}
}

func TestTablePathRejectsInjection(t *testing.T) {
	r := NewRepository()

	got, err := r.tablePath("proj", "ds", "tbl")
	if err != nil {
		t.Fatalf("tablePath returned unexpected error: %v", err)
	}
	if want := "proj.ds.tbl"; got != want {
		t.Errorf("tablePath = %q, want %q", got, want)
	}

	// The payload below escaped the backtick-quoted identifier and dropped a
	// table when escaping alone was relied upon; it must now be rejected
	// before any SQL is built.
	cases := []struct{ project, dataset, table string }{
		{"a`; DROP TABLE victim; --", "ds", "tbl"},
		{"proj", "d`s", "tbl"},
		{"proj", "ds", "a\\`; DROP TABLE victim; --"},
	}
	for _, c := range cases {
		if _, err := r.tablePath(c.project, c.dataset, c.table); err == nil {
			t.Errorf("tablePath(%q, %q, %q) returned nil, want error", c.project, c.dataset, c.table)
		}
	}
}

func TestRoutinePathRejectsInjection(t *testing.T) {
	r := NewRepository()

	got, err := r.routinePath("proj", "ds", "fn")
	if err != nil {
		t.Fatalf("routinePath returned unexpected error: %v", err)
	}
	if want := "proj.ds.fn"; got != want {
		t.Errorf("routinePath = %q, want %q", got, want)
	}

	if _, err := r.routinePath("proj", "ds", "fn`; DROP TABLE victim; --"); err == nil {
		t.Error("routinePath with a backtick in the routine ID returned nil, want error")
	}
}

func TestEscapeIdent(t *testing.T) {
	if got, want := escapeIdent("plain"), "plain"; got != want {
		t.Errorf("escapeIdent(plain) = %q, want %q", got, want)
	}
	if got := escapeIdent("a`b"); !strings.Contains(got, "``") {
		t.Errorf("escapeIdent(a`b) = %q, want a doubled backtick", got)
	}
}

func TestBytesDecoder(t *testing.T) {
	raw := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07}
	encoded := base64.StdEncoding.EncodeToString(raw)

	bytesCol := types.NewColumn("data", types.BYTES)
	dec := compileBytesDecoder(bytesCol)
	if dec == nil {
		t.Fatal("compileBytesDecoder(BYTES) returned nil")
	}

	t.Run("returns nil decoder for non-BYTES columns and structs", func(t *testing.T) {
		nonBytes := []*types.Column{
			types.NewColumn("s", types.STRING),
			types.NewColumn("arr", types.INT64, types.ColumnMode(types.RepeatedMode)),
			types.NewColumn("st", types.STRUCT, types.ColumnFields(
				types.NewColumn("a", types.STRING),
				types.NewColumn("b", types.INT64),
			)),
		}
		for _, col := range nonBytes {
			if got := compileBytesDecoder(col); got != nil {
				t.Errorf("compileBytesDecoder(%s) = %#v, want nil", col.Name, got)
			}
		}
	})

	t.Run("decodes base64 string to raw bytes", func(t *testing.T) {
		got, err := dec.decode(encoded)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		b, ok := got.([]byte)
		if !ok || !bytes.Equal(b, raw) {
			t.Fatalf("got %#v, want %x", got, raw)
		}
	})

	t.Run("preserves empty base64 string as non-nil empty byte slice", func(t *testing.T) {
		got, err := dec.decode("")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		b, ok := got.([]byte)
		if !ok || b == nil || len(b) != 0 {
			t.Fatalf("got %#v (isNil=%v), want non-nil empty []byte", got, b == nil)
		}
	})

	t.Run("passes raw []byte through and normalizes typed-nil []byte to nil", func(t *testing.T) {
		got, err := dec.decode(raw)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if b, ok := got.([]byte); !ok || !bytes.Equal(b, raw) {
			t.Fatalf("got %#v, want %x", got, raw)
		}

		gotEmpty, err := dec.decode([]byte{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if b, ok := gotEmpty.([]byte); !ok || b == nil || len(b) != 0 {
			t.Fatalf("got %#v, want non-nil empty []byte", gotEmpty)
		}

		var typedNil []byte
		gotNil, err := dec.decode(typedNil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if gotNil != nil {
			t.Fatalf("typed-nil []byte decoded to %#v, want untyped nil", gotNil)
		}
	})

	t.Run("rejects invalid base64", func(t *testing.T) {
		if _, err := dec.decode("!!!not-base64!!!"); err == nil {
			t.Fatal("expected error for invalid base64, got nil")
		}
	})

	t.Run("handles lowercase schema type and mode", func(t *testing.T) {
		col := &types.Column{
			Name: "items",
			Type: types.Type("record"),
			Mode: types.Mode("repeated"),
			Fields: []*types.Column{
				{Name: "Payload", Type: types.Type("bytes"), Mode: types.Mode("nullable")},
				{Name: "Label", Type: types.Type("string"), Mode: types.Mode("nullable")},
			},
		}
		d := compileBytesDecoder(col)
		if d == nil {
			t.Fatal("compileBytesDecoder returned nil for lowercase record/repeated/bytes schema")
		}
		in := []interface{}{
			[]map[string]interface{}{{"payload": encoded}, {"label": "keep"}},
			map[string]interface{}{"PAYLOAD": encoded, "label": "keep2"},
		}
		got, err := d.decode(in)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		elems := got.([]interface{})
		first := elems[0].([]map[string]interface{})
		if !bytes.Equal(first[0]["payload"].([]byte), raw) || first[1]["label"].(string) != "keep" {
			t.Fatalf("unexpected first struct element: %#v", first)
		}
		second := elems[1].(map[string]interface{})
		if !bytes.Equal(second["PAYLOAD"].([]byte), raw) || second["label"].(string) != "keep2" {
			t.Fatalf("unexpected second struct element: %#v", second)
		}
	})

	t.Run("repeated BYTES fast-path and bare []byte rejection", func(t *testing.T) {
		repCol := types.NewColumn("parts", types.BYTES, types.ColumnMode(types.RepeatedMode))
		repDec := compileBytesDecoder(repCol)
		if repDec == nil {
			t.Fatal("compileBytesDecoder returned nil for repeated BYTES")
		}
		got, err := repDec.decode([][]byte{raw, {}, nil})
		if err != nil {
			t.Fatalf("unexpected error for [][]byte: %v", err)
		}
		elems := got.([]interface{})
		if len(elems) != 3 || !bytes.Equal(elems[0].([]byte), raw) || len(elems[1].([]byte)) != 0 || elems[2] != nil {
			t.Fatalf("unexpected [][]byte decode result: %#v", elems)
		}

		if _, err := repDec.decode(raw); err == nil {
			t.Fatal("expected error when bare []byte is passed to REPEATED BYTES column")
		}
	})

	t.Run("decodes deeply nested struct/array/struct/bytes with nulls", func(t *testing.T) {
		deepCol := types.NewColumn("outer", types.STRUCT, types.ColumnFields(
			types.NewColumn("groups", types.RECORD, types.ColumnMode(types.RepeatedMode), types.ColumnFields(
				types.NewColumn("blobs", types.BYTES, types.ColumnMode(types.RepeatedMode)),
			)),
		))
		deepDec := compileBytesDecoder(deepCol)
		if deepDec == nil {
			t.Fatal("compileBytesDecoder returned nil for deeply nested BYTES")
		}
		in := map[string]interface{}{
			"groups": []interface{}{
				map[string]interface{}{"blobs": []interface{}{encoded, "", nil}},
				nil,
			},
		}
		got, err := deepDec.decode(in)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		groups := got.(map[string]interface{})["groups"].([]interface{})
		blobs := groups[0].(map[string]interface{})["blobs"].([]interface{})
		if !bytes.Equal(blobs[0].([]byte), raw) {
			t.Fatalf("blobs[0] = %#v, want %x", blobs[0], raw)
		}
		if b, ok := blobs[1].([]byte); !ok || b == nil || len(b) != 0 {
			t.Fatalf("blobs[1] = %#v, want non-nil empty []byte", blobs[1])
		}
		if blobs[2] != nil {
			t.Fatalf("blobs[2] = %#v, want nil", blobs[2])
		}
		if groups[1] != nil {
			t.Fatalf("groups[1] = %#v, want nil", groups[1])
		}

		// Typed-nil struct map/slice and typed-nil repeated slice must stay SQL NULL.
		var typedNilMap map[string]interface{}
		if gotNil, err := deepDec.decode(typedNilMap); err != nil || gotNil != nil {
			t.Fatalf("typed-nil struct map decoded to (%#v, %v), want (nil, nil)", gotNil, err)
		}
		var typedNilStructSlice []map[string]interface{}
		if gotNil, err := deepDec.decode(typedNilStructSlice); err != nil || gotNil != nil {
			t.Fatalf("typed-nil struct slice decoded to (%#v, %v), want (nil, nil)", gotNil, err)
		}
		repDec := compileBytesDecoder(types.NewColumn("parts", types.BYTES, types.ColumnMode(types.RepeatedMode)))
		var typedNilBytesSlice [][]byte
		if gotNil, err := repDec.decode(typedNilBytesSlice); err != nil || gotNil != nil {
			t.Fatalf("typed-nil [][]byte decoded to (%#v, %v), want (nil, nil)", gotNil, err)
		}
	})
}

func TestQueryParameterValueToGoValueBytes(t *testing.T) {
	r := NewRepository()
	raw := []byte{0x0a, 0x0b, 0x0c}
	encoded := base64.StdEncoding.EncodeToString(raw)

	t.Run("scalar BYTES and empty BYTES", func(t *testing.T) {
		got, err := r.queryParameterValueToGoValue(
			&bigqueryv2.QueryParameterType{Type: "BYTES"},
			&bigqueryv2.QueryParameterValue{Value: encoded},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if b, ok := got.([]byte); !ok || !bytes.Equal(b, raw) {
			t.Fatalf("got %#v, want %x", got, raw)
		}

		gotEmpty, err := r.queryParameterValueToGoValue(
			&bigqueryv2.QueryParameterType{Type: "BYTES"},
			&bigqueryv2.QueryParameterValue{Value: ""},
		)
		if err != nil {
			t.Fatalf("unexpected error for empty BYTES: %v", err)
		}
		if b, ok := gotEmpty.([]byte); !ok || b == nil || len(b) != 0 {
			t.Fatalf("got %#v, want non-nil empty []byte", gotEmpty)
		}
	})

	t.Run("nested STRUCT and ARRAY BYTES with case-insensitive field matching", func(t *testing.T) {
		ptype := &bigqueryv2.QueryParameterType{
			Type: "STRUCT",
			StructTypes: []*bigqueryv2.QueryParameterTypeStructTypes{
				{Name: "Raw", Type: &bigqueryv2.QueryParameterType{Type: "BYTES"}},
				{Name: "Parts", Type: &bigqueryv2.QueryParameterType{
					Type:      "ARRAY",
					ArrayType: &bigqueryv2.QueryParameterType{Type: "BYTES"},
				}},
			},
		}
		pval := &bigqueryv2.QueryParameterValue{
			StructValues: map[string]bigqueryv2.QueryParameterValue{
				"raw": {Value: encoded},
				"PARTS": {ArrayValues: []*bigqueryv2.QueryParameterValue{
					{Value: encoded},
					{Value: ""},
					nil,
				}},
			},
		}
		got, err := r.queryParameterValueToGoValue(ptype, pval)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		st, ok := got.(map[string]interface{})
		if !ok {
			t.Fatalf("got %T, want map[string]interface{}", got)
		}
		if b, ok := st["raw"].([]byte); !ok || !bytes.Equal(b, raw) {
			t.Fatalf("st[raw] = %#v, want %x", st["raw"], raw)
		}
		parts, ok := st["PARTS"].([]interface{})
		if !ok || len(parts) != 3 {
			t.Fatalf("st[PARTS] = %#v, want 3 elements", st["PARTS"])
		}
		if b, ok := parts[0].([]byte); !ok || !bytes.Equal(b, raw) {
			t.Fatalf("parts[0] = %#v, want %x", parts[0], raw)
		}
		if b, ok := parts[1].([]byte); !ok || b == nil || len(b) != 0 {
			t.Fatalf("parts[1] = %#v, want non-nil empty []byte", parts[1])
		}
		if parts[2] != nil {
			t.Fatalf("parts[2] = %#v, want nil", parts[2])
		}
	})

	t.Run("falls back to data-driven ArrayValues when ParameterType.Type is empty", func(t *testing.T) {
		got, err := r.queryParameterValueToGoValue(
			&bigqueryv2.QueryParameterType{},
			&bigqueryv2.QueryParameterValue{
				ArrayValues: []*bigqueryv2.QueryParameterValue{
					{Value: "a"},
					{Value: "b"},
				},
			},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		arr, ok := got.([]interface{})
		if !ok || len(arr) != 2 || arr[0] != "a" || arr[1] != "b" {
			t.Fatalf("got %#v, want [a b]", got)
		}
	})

	t.Run("rejects invalid base64 in scalar, ARRAY, and STRUCT BYTES params", func(t *testing.T) {
		if _, err := r.queryParameterValueToGoValue(
			&bigqueryv2.QueryParameterType{Type: "BYTES"},
			&bigqueryv2.QueryParameterValue{Value: "!!!invalid!!!"},
		); err == nil {
			t.Fatal("expected error for invalid scalar BYTES param")
		}
		if _, err := r.queryParameterValueToGoValue(
			&bigqueryv2.QueryParameterType{Type: "ARRAY", ArrayType: &bigqueryv2.QueryParameterType{Type: "BYTES"}},
			&bigqueryv2.QueryParameterValue{ArrayValues: []*bigqueryv2.QueryParameterValue{{Value: "!!!invalid!!!"}}},
		); err == nil {
			t.Fatal("expected error for invalid ARRAY<BYTES> param")
		}
		if _, err := r.queryParameterValueToGoValue(
			&bigqueryv2.QueryParameterType{
				Type: "STRUCT",
				StructTypes: []*bigqueryv2.QueryParameterTypeStructTypes{
					{Name: "Raw", Type: &bigqueryv2.QueryParameterType{Type: "BYTES"}},
				},
			},
			&bigqueryv2.QueryParameterValue{
				StructValues: map[string]bigqueryv2.QueryParameterValue{
					"Raw": {Value: "!!!invalid!!!"},
				},
			},
		); err == nil {
			t.Fatal("expected error for invalid STRUCT<BYTES> param")
		}
	})
}
