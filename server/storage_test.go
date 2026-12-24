// FYI: https://cloud.google.com/bigquery/docs/reference/storage/libraries?hl=ja#client-libraries-usage-go
package server_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	bqStorage "cloud.google.com/go/bigquery/storage/apiv1"
	storagepb "cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"cloud.google.com/go/bigquery/storage/managedwriter"
	"cloud.google.com/go/bigquery/storage/managedwriter/adapt"
	"github.com/GoogleCloudPlatform/golang-samples/bigquery/snippets/managedwriter/exampleproto"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/goccy/bigquery-emulator/server"
	"github.com/goccy/go-json"
	gax "github.com/googleapis/gax-go/v2"
	goavro "github.com/linkedin/goavro/v2"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/goccy/bigquery-emulator/types"
)

var (
	rpcOpts = gax.WithGRPCOptions(
		grpc.MaxCallRecvMsgSize(1024 * 1024 * 129),
	)
	outputColumns = []string{"id", "name", "structarr", "birthday", "skillNum", "created_at"}
)

func TestStorageReadAVRO(t *testing.T) {
	const (
		project = "test"
		dataset = "dataset1"
		table   = "table_a"
	)
	ctx := context.Background()
	bqServer, err := server.New(server.TempStorage)
	if err != nil {
		t.Fatal(err)
	}
	if err := bqServer.Load(server.YAMLSource(filepath.Join("testdata", "data.yaml"))); err != nil {
		t.Fatal(err)
	}
	testServer := bqServer.TestServer()
	defer func() {
		testServer.Close()
		bqServer.Close()
	}()
	opts, err := testServer.GRPCClientOptions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	bqReadClient, err := bqStorage.NewBigQueryReadClient(ctx, opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer bqReadClient.Close()

	readTable := fmt.Sprintf("projects/%s/datasets/%s/tables/%s", project, dataset, table)

	tableReadOptions := &storagepb.ReadSession_TableReadOptions{
		SelectedFields: outputColumns,
		RowRestriction: `id = 1`,
	}

	createReadSessionRequest := &storagepb.CreateReadSessionRequest{
		Parent: fmt.Sprintf("projects/%s", project),
		ReadSession: &storagepb.ReadSession{
			Table:       readTable,
			DataFormat:  storagepb.DataFormat_AVRO,
			ReadOptions: tableReadOptions,
		},
		MaxStreamCount: 1,
	}

	// Create the session from the request.
	session, err := bqReadClient.CreateReadSession(ctx, createReadSessionRequest, rpcOpts)
	if err != nil {
		t.Fatalf("CreateReadSession: %v", err)
	}
	if len(session.GetStreams()) == 0 {
		t.Fatalf("no streams in session.  if this was a small query result, consider writing to output to a named table.")
	}

	// We'll use only a single stream for reading data from the table.  Because
	// of dynamic sharding, this will yield all the rows in the table. However,
	// if you wanted to fan out multiple readers you could do so by having a
	// increasing the MaxStreamCount.
	readStream := session.GetStreams()[0].Name

	// streamCtx lets either goroutine unblock the other on failure: the
	// decoder cancels it when it stops, which aborts the reader's stream.
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := make(chan *storagepb.ReadRowsResponse)

	// Use a waitgroup to coordinate the reading and decoding goroutines.
	var wg sync.WaitGroup

	// Start the reading in one goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Always close ch so the decoder goroutine cannot block forever
		// waiting for rows that will never arrive.
		defer close(ch)
		if err := processStream(t, streamCtx, bqReadClient, readStream, ch); err != nil {
			t.Errorf("processStream failure: %v", err)
		}
	}()

	// Start Avro processing and decoding in another goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Cancel the read stream when decoding stops so the reader
		// goroutine cannot block forever sending on ch.
		defer cancel()
		if err := processAvro(t, streamCtx, session.GetAvroSchema().GetSchema(), ch); err != nil {
			t.Errorf("error processing %s: %v", storagepb.DataFormat_AVRO, err)
		}
	}()

	// Wait until both the reading and decoding goroutines complete.
	wg.Wait()
}

func TestStorageReadARROW(t *testing.T) {
	const (
		project = "test"
		dataset = "dataset1"
		table   = "table_a"
	)
	ctx := context.Background()
	bqServer, err := server.New(server.TempStorage)
	if err != nil {
		t.Fatal(err)
	}
	if err := bqServer.Load(server.YAMLSource(filepath.Join("testdata", "data.yaml"))); err != nil {
		t.Fatal(err)
	}
	testServer := bqServer.TestServer()
	defer func() {
		testServer.Close()
		bqServer.Close()
	}()
	opts, err := testServer.GRPCClientOptions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	bqReadClient, err := bqStorage.NewBigQueryReadClient(ctx, opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer bqReadClient.Close()

	readTable := fmt.Sprintf("projects/%s/datasets/%s/tables/%s", project, dataset, table)

	tableReadOptions := &storagepb.ReadSession_TableReadOptions{
		SelectedFields: outputColumns,
		RowRestriction: `id = 1`,
	}

	createReadSessionRequest := &storagepb.CreateReadSessionRequest{
		Parent: fmt.Sprintf("projects/%s", project),
		ReadSession: &storagepb.ReadSession{
			Table:       readTable,
			DataFormat:  storagepb.DataFormat_ARROW,
			ReadOptions: tableReadOptions,
		},
		MaxStreamCount: 1,
	}

	// Create the session from the request.
	session, err := bqReadClient.CreateReadSession(ctx, createReadSessionRequest, rpcOpts)
	if err != nil {
		t.Fatalf("CreateReadSession: %v", err)
	}
	if len(session.GetStreams()) == 0 {
		t.Fatalf("no streams in session.  if this was a small query result, consider writing to output to a named table.")
	}

	// We'll use only a single stream for reading data from the table.  Because
	// of dynamic sharding, this will yield all the rows in the table. However,
	// if you wanted to fan out multiple readers you could do so by having a
	// increasing the MaxStreamCount.
	readStream := session.GetStreams()[0].Name

	// streamCtx lets either goroutine unblock the other on failure: the
	// decoder cancels it when it stops, which aborts the reader's stream.
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := make(chan *storagepb.ReadRowsResponse)

	// Use a waitgroup to coordinate the reading and decoding goroutines.
	var wg sync.WaitGroup

	// Start the reading in one goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Always close ch so the decoder goroutine cannot block forever
		// waiting for rows that will never arrive.
		defer close(ch)
		if err := processStream(t, streamCtx, bqReadClient, readStream, ch); err != nil {
			t.Errorf("processStream failure: %v", err)
		}
	}()

	// Start Arrow processing and decoding in another goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Cancel the read stream when decoding stops so the reader
		// goroutine cannot block forever sending on ch.
		defer cancel()
		if err := processArrow(t, streamCtx, session.GetArrowSchema().GetSerializedSchema(), ch); err != nil {
			t.Errorf("error processing %s: %v", storagepb.DataFormat_ARROW, err)
		}
	}()

	// Wait until both the reading and decoding goroutines complete.
	wg.Wait()
}

func processStream(t *testing.T, ctx context.Context, client *bqStorage.BigQueryReadClient, st string, ch chan<- *storagepb.ReadRowsResponse) error {
	var offset int64

	// Streams may be long-running.  Rather than using a global retry for the
	// stream, implement a retry that resets once progress is made.
	retryLimit := 3
	retries := 0
	for {
		// Send the initiating request to start streaming row blocks.
		rowStream, err := client.ReadRows(ctx, &storagepb.ReadRowsRequest{
			ReadStream: st,
			Offset:     offset,
		}, rpcOpts)
		if err != nil {
			return fmt.Errorf("couldn't invoke ReadRows: %v", err)
		}

		// Process the streamed responses.
		for {
			r, err := rowStream.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				// If there is an error, check whether it is a retryable
				// error with a retry delay and sleep instead of increasing
				// retries count.
				var retryDelayDuration time.Duration
				if errorStatus, ok := status.FromError(err); ok && errorStatus.Code() == codes.ResourceExhausted {
					for _, detail := range errorStatus.Details() {
						retryInfo, ok := detail.(*errdetails.RetryInfo)
						if !ok {
							continue
						}
						retryDelay := retryInfo.GetRetryDelay()
						retryDelayDuration = time.Duration(retryDelay.Seconds)*time.Second + time.Duration(retryDelay.Nanos)*time.Nanosecond
						break
					}
				}
				if retryDelayDuration != 0 {
					t.Logf("processStream failed with a retryable error, retrying in %v", retryDelayDuration)
					time.Sleep(retryDelayDuration)
				} else {
					retries++
					if retries >= retryLimit {
						return fmt.Errorf("processStream retries exhausted: %v", err)
					}
				}
				// break the inner loop, and try to recover by starting a new streaming
				// ReadRows call at the last known good offset.
				break
			} else {
				// Reset retries after a successful response.
				retries = 0
			}

			rc := r.GetRowCount()
			if rc > 0 {
				// Bookmark our progress in case of retries and send the rowblock on the channel.
				offset = offset + rc
				// We're making progress, reset retries.
				retries = 0
				select {
				case ch <- r:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
	}
}

// processAvro receives row blocks from a channel, and uses the provided Avro
// schema to decode the blocks into individual row messages for printing.  Will
// continue to run until the channel is closed or the provided context is
// cancelled.
func processAvro(t *testing.T, ctx context.Context, schema string, ch <-chan *storagepb.ReadRowsResponse) error {
	// Establish a decoder that can process blocks of messages using the
	// reference schema. All blocks share the same schema, so the decoder
	// can be long-lived.
	codec, err := goavro.NewCodec(schema)
	if err != nil {
		return fmt.Errorf("couldn't create codec: %v", err)
	}

	for {
		select {
		case <-ctx.Done():
			// Context was cancelled.  Stop.
			return ctx.Err()
		case rows, ok := <-ch:
			if !ok {
				// Channel closed, no further avro messages.  Stop.
				return nil
			}
			undecoded := rows.GetAvroRows().GetSerializedBinaryRows()
			for len(undecoded) > 0 {
				datum, remainingBytes, err := codec.NativeFromBinary(undecoded)

				if err != nil {
					if err == io.EOF {
						break
					}
					return fmt.Errorf("decoding error with %d bytes remaining: %v", len(undecoded), err)
				}
				validateDatum(t, datum)
				undecoded = remainingBytes
			}
		}
	}
}

func processArrow(t *testing.T, ctx context.Context, schema []byte, ch <-chan *storagepb.ReadRowsResponse) error {
	mem := memory.NewGoAllocator()
	buf := bytes.NewBuffer(schema)
	r, err := ipc.NewReader(buf, ipc.WithAllocator(mem))
	if err != nil {
		return err
	}
	aschema := r.Schema()
	for {
		select {
		case <-ctx.Done():
			// Context was cancelled.  Stop.
			return ctx.Err()
		case rows, ok := <-ch:
			if !ok {
				// Channel closed, no further arrow messages.  Stop.
				return nil
			}
			undecoded := rows.GetArrowRecordBatch().GetSerializedRecordBatch()
			if len(undecoded) > 0 {
				buf = bytes.NewBuffer(undecoded)
				r, err = ipc.NewReader(buf, ipc.WithAllocator(mem), ipc.WithSchema(aschema))
				if err != nil {
					return err
				}
				for r.Next() {
					rec := r.Record()
					validateArrowRecord(t, rec)
				}
			}
		}
	}
}

func validateArrowRecord(t *testing.T, record arrow.Record) {
	out, err := record.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	list := []map[string]interface{}{}
	if err := json.Unmarshal(out, &list); err != nil {
		t.Fatal(err)
	}
	if len(list) == 0 {
		t.Fatal("failed to get arrow record")
	}
	first := list[0]
	if len(first) != len(outputColumns) {
		t.Fatalf("failed to get arrow record %+v", first)
	}
}

func validateDatum(t *testing.T, d interface{}) {
	m, ok := d.(map[string]interface{})
	if !ok {
		t.Logf("failed type assertion: %v", d)
	}
	if len(m) != len(outputColumns) {
		t.Fatalf("failed to receive table data. expected columns %v but got %v", outputColumns, m)
	}
}

func TestStorageWrite(t *testing.T) {
	for _, test := range []struct {
		name                            string
		streamType                      storagepb.WriteStream_Type
		isDefaultStream                 bool
		expectedRowsAfterFirstWrite     int
		expectedRowsAfterSecondWrite    int
		expectedRowsAfterThirdWrite     int
		expectedRowsAfterExplicitCommit int
	}{
		{
			name:                            "pending",
			streamType:                      storagepb.WriteStream_PENDING,
			expectedRowsAfterFirstWrite:     0,
			expectedRowsAfterSecondWrite:    0,
			expectedRowsAfterThirdWrite:     0,
			expectedRowsAfterExplicitCommit: 6,
		},
		{
			name:                            "committed",
			streamType:                      storagepb.WriteStream_COMMITTED,
			expectedRowsAfterFirstWrite:     1,
			expectedRowsAfterSecondWrite:    4,
			expectedRowsAfterThirdWrite:     6,
			expectedRowsAfterExplicitCommit: 6,
		},
		{
			name:                            "default",
			streamType:                      storagepb.WriteStream_COMMITTED,
			isDefaultStream:                 true,
			expectedRowsAfterFirstWrite:     1,
			expectedRowsAfterSecondWrite:    4,
			expectedRowsAfterThirdWrite:     6,
			expectedRowsAfterExplicitCommit: 6,
		},
	} {
		const (
			projectID = "test"
			datasetID = "test"
			tableID   = "sample"
		)

		ctx := context.Background()
		bqServer, err := server.New(server.TempStorage)
		if err != nil {
			t.Fatal(err)
		}
		if err := bqServer.Load(
			server.StructSource(
				types.NewProject(
					projectID,
					types.NewDataset(
						datasetID,
						types.NewTable(
							tableID,
							[]*types.Column{
								types.NewColumn("bool_col", types.BOOL),
								types.NewColumn("bytes_col", types.BYTES),
								types.NewColumn("float64_col", types.FLOAT64),
								types.NewColumn("int64_col", types.INT64),
								types.NewColumn("string_col", types.STRING),
								types.NewColumn("date_col", types.DATE),
								types.NewColumn("datetime_col", types.DATETIME),
								types.NewColumn("geography_col", types.GEOGRAPHY),
								types.NewColumn("numeric_col", types.NUMERIC),
								types.NewColumn("bignumeric_col", types.BIGNUMERIC),
								types.NewColumn("time_col", types.TIME),
								types.NewColumn("timestamp_col", types.TIMESTAMP),
								types.NewColumn("int64_list", types.INT64, types.ColumnMode(types.RepeatedMode)),
								types.NewColumn(
									"struct_col",
									types.STRUCT,
									types.ColumnFields(
										types.NewColumn("sub_int_col", types.INT64),
									),
								),
								types.NewColumn(
									"struct_list",
									types.STRUCT,
									types.ColumnFields(
										types.NewColumn("sub_int_col", types.INT64),
									),
									types.ColumnMode(types.RepeatedMode),
								),
							},
							nil,
						),
					),
				),
			),
		); err != nil {
			t.Fatal(err)
		}
		testServer := bqServer.TestServer()
		defer func() {
			testServer.Close()
			bqServer.Close()
		}()
		opts, err := testServer.GRPCClientOptions(ctx)
		if err != nil {
			t.Fatal(err)
		}

		client, err := managedwriter.NewClient(ctx, projectID, opts...)
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		t.Run(test.name, func(t *testing.T) {
			var writeStreamName string
			fullTableName := fmt.Sprintf("projects/%s/datasets/%s/tables/%s", projectID, datasetID, tableID)
			if !test.isDefaultStream {
				writeStream, err := client.CreateWriteStream(ctx, &storagepb.CreateWriteStreamRequest{
					Parent: fullTableName,
					WriteStream: &storagepb.WriteStream{
						Type: test.streamType,
					},
				})
				if err != nil {
					t.Fatalf("CreateWriteStream: %v", err)
				}
				writeStreamName = writeStream.GetName()
			}
			m := &exampleproto.SampleData{}
			descriptorProto, err := adapt.NormalizeDescriptor(m.ProtoReflect().Descriptor())
			if err != nil {
				t.Fatalf("NormalizeDescriptor: %v", err)
			}
			var writerOptions []managedwriter.WriterOption
			if test.isDefaultStream {
				writerOptions = append(writerOptions, managedwriter.WithType(managedwriter.DefaultStream))
				writerOptions = append(writerOptions, managedwriter.WithDestinationTable(fullTableName))
			} else {
				writerOptions = append(writerOptions, managedwriter.WithStreamName(writeStreamName))
			}
			writerOptions = append(writerOptions, managedwriter.WithSchemaDescriptor(descriptorProto))
			managedStream, err := client.NewManagedStream(
				ctx,
				writerOptions...,
			)
			if err != nil {
				t.Fatalf("NewManagedStream: %v", err)
			}

			bqClient, err := bigquery.NewClient(
				ctx,
				projectID,
				option.WithEndpoint(testServer.URL),
				option.WithoutAuthentication(),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer bqClient.Close()

			rows, err := generateExampleMessages(1)
			if err != nil {
				t.Fatalf("generateExampleMessages: %v", err)
			}

			var (
				curOffset int64
				results   []*managedwriter.AppendResult
			)
			result, err := managedStream.AppendRows(ctx, rows, managedwriter.WithOffset(0))
			if err != nil {
				t.Fatalf("AppendRows first call error: %v", err)
			}
			// managedwriter's AppendRows returns a future; the gRPC
			// request itself is sent (and acknowledged) asynchronously.
			// Wait for the ACK before issuing the Read below — otherwise
			// the Read can race the server's COMMITTED-stream insert and
			// observe an empty (or partial) table. The wazero-backed
			// SQL engine was slow enough to hide the race; a native-Go
			// engine (e.g. wasm2go) surfaces it as a flake on the first
			// / second AppendRows iteration.
			if _, err := result.GetResult(ctx); err != nil {
				t.Fatalf("first AppendRows result error: %v", err)
			}

			iter := bqClient.Dataset(datasetID).Table(tableID).Read(ctx)
			resultRowCount := countRows(t, iter)
			if resultRowCount != test.expectedRowsAfterFirstWrite {
				t.Fatalf("expected the number of rows after first AppendRows %d but got %d", test.expectedRowsAfterFirstWrite, resultRowCount)
			}

			results = append(results, result)
			curOffset = curOffset + 1
			rows, err = generateExampleMessages(3)
			if err != nil {
				t.Fatalf("generateExampleMessages: %v", err)
			}
			result, err = managedStream.AppendRows(ctx, rows, managedwriter.WithOffset(curOffset))
			if err != nil {
				t.Fatalf("AppendRows second call error: %v", err)
			}
			if _, err := result.GetResult(ctx); err != nil {
				t.Fatalf("second AppendRows result error: %v", err)
			}

			iter = bqClient.Dataset(datasetID).Table(tableID).Read(ctx)
			resultRowCount = countRows(t, iter)
			if resultRowCount != test.expectedRowsAfterSecondWrite {
				t.Fatalf("expected the number of rows after second AppendRows %d but got %d", test.expectedRowsAfterSecondWrite, resultRowCount)
			}

			results = append(results, result)
			curOffset = curOffset + 3
			rows, err = generateExampleMessages(2)
			if err != nil {
				t.Fatalf("generateExampleMessages: %v", err)
			}
			result, err = managedStream.AppendRows(ctx, rows, managedwriter.WithOffset(curOffset))
			if err != nil {
				t.Fatalf("AppendRows third call error: %v", err)
			}
			results = append(results, result)

			for k, v := range results {
				recvOffset, err := v.GetResult(ctx)
				if err != nil {
					t.Fatalf("append %d returned error: %v", k, err)
				}
				t.Logf("Successfully appended data at offset %d", recvOffset)
			}

			iter = bqClient.Dataset(datasetID).Table(tableID).Read(ctx)
			resultRowCount = countRows(t, iter)
			if resultRowCount != test.expectedRowsAfterThirdWrite {
				t.Fatalf("expected the number of rows after third AppendRows %d but got %d", test.expectedRowsAfterThirdWrite, resultRowCount)
			}

			rowCount, err := managedStream.Finalize(ctx)
			if err != nil {
				t.Fatalf("error during Finalize: %v", err)
			}

			t.Logf("Stream %s finalized with %d rows", managedStream.StreamName(), rowCount)

			req := &storagepb.BatchCommitWriteStreamsRequest{
				Parent:       managedwriter.TableParentFromStreamName(managedStream.StreamName()),
				WriteStreams: []string{managedStream.StreamName()},
			}

			resp, err := client.BatchCommitWriteStreams(ctx, req)
			if err != nil {
				t.Fatalf("client.BatchCommit: %v", err)
			}
			if len(resp.GetStreamErrors()) > 0 {
				t.Fatalf("stream errors present: %v", resp.GetStreamErrors())
			}

			iter = bqClient.Dataset(datasetID).Table(tableID).Read(ctx)
			resultRowCount = countRows(t, iter)
			if resultRowCount != test.expectedRowsAfterExplicitCommit {
				t.Fatalf("expected the number of rows after Finalize %d but got %d", test.expectedRowsAfterExplicitCommit, resultRowCount)
			}

			t.Logf("Table data committed at %s", resp.GetCommitTime().AsTime().Format(time.RFC3339Nano))
		})
	}
}

func countRows(t *testing.T, iter *bigquery.RowIterator) int {
	var resultRowCount int
	for {
		v := map[string]bigquery.Value{}
		if err := iter.Next(&v); err != nil {
			if err == iterator.Done {
				break
			}
			t.Fatal(err)
		}
		resultRowCount++
	}
	return resultRowCount
}

func generateExampleMessages(numMessages int) ([][]byte, error) {
	msgs := make([][]byte, numMessages)
	for i := 0; i < numMessages; i++ {

		random := rand.New(rand.NewSource(time.Now().UnixNano()))

		// Our example data embeds an array of structs, so we'll construct that first.
		sList := make([]*exampleproto.SampleStruct, 5)
		for i := 0; i < int(random.Int63n(5)+1); i++ {
			sList[i] = &exampleproto.SampleStruct{
				SubIntCol: proto.Int64(random.Int63()),
			}
		}

		m := &exampleproto.SampleData{
			BoolCol:    proto.Bool(true),
			BytesCol:   []byte("some bytes"),
			Float64Col: proto.Float64(3.14),
			Int64Col:   proto.Int64(123),
			StringCol:  proto.String("example string value"),

			// These types require special encoding/formatting to transmit.

			// DATE values are number of days since the Unix epoch.

			DateCol: proto.Int32(int32(time.Now().UnixNano() / 86400000000000)),

			// DATETIME uses the literal format.
			DatetimeCol: proto.String("2022-01-01 12:13:14.000000"),

			// GEOGRAPHY uses Well-Known-Text (WKT) format.
			GeographyCol: proto.String("POINT(-122.350220 47.649154)"),

			// NUMERIC and BIGNUMERIC can be passed as string, or more efficiently
			// using a packed byte representation.
			NumericCol:    proto.String("99999999999999999999999999999.999999999"),
			BignumericCol: proto.String("578960446186580977117854925043439539266.34992332820282019728792003956564819967"),

			// TIME also uses literal format.
			TimeCol: proto.String("12:13:14.000000"),

			// TIMESTAMP uses microseconds since Unix epoch.
			TimestampCol: proto.Int64(time.Now().UnixNano() / 1000),

			// Int64List is an array of INT64 types.
			Int64List: []int64{2, 4, 6, 8},

			// This is a required field, and thus must be present.
			RowNum: proto.Int64(23),

			// StructCol is a single nested message.
			StructCol: &exampleproto.SampleStruct{
				SubIntCol: proto.Int64(random.Int63()),
			},

			// StructList is a repeated array of a nested message.
			StructList: sList,
		}
		b, err := proto.Marshal(m)
		if err != nil {
			return nil, fmt.Errorf("error generating message %d: %w", i, err)
		}
		msgs[i] = b
	}
	return msgs, nil
}

// TestIssue382CreateReadSessionWithoutReadOptions is a regression test for
// https://github.com/goccy/bigquery-emulator/issues/382: CreateReadSession
// panicked with a nil pointer dereference when the request's ReadSession
// carried no ReadOptions (a valid request shape — read the whole table with
// no column projection or row restriction).
func TestIssue382CreateReadSessionWithoutReadOptions(t *testing.T) {
	const (
		project = "test"
		dataset = "dataset1"
		table   = "table_a"
	)
	ctx := context.Background()
	bqServer, err := server.New(server.TempStorage)
	if err != nil {
		t.Fatal(err)
	}
	if err := bqServer.Load(server.YAMLSource(filepath.Join("testdata", "data.yaml"))); err != nil {
		t.Fatal(err)
	}
	testServer := bqServer.TestServer()
	defer func() {
		testServer.Close()
		bqServer.Close()
	}()
	opts, err := testServer.GRPCClientOptions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	bqReadClient, err := bqStorage.NewBigQueryReadClient(ctx, opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer bqReadClient.Close()

	// ReadSession deliberately carries no ReadOptions.
	req := &storagepb.CreateReadSessionRequest{
		Parent: fmt.Sprintf("projects/%s", project),
		ReadSession: &storagepb.ReadSession{
			Table: fmt.Sprintf("projects/%s/datasets/%s/tables/%s",
				project, dataset, table),
			DataFormat: storagepb.DataFormat_AVRO,
		},
		MaxStreamCount: 1,
	}
	session, err := bqReadClient.CreateReadSession(ctx, req, rpcOpts)
	if err != nil {
		t.Fatalf("CreateReadSession without ReadOptions: %v", err)
	}
	if len(session.GetStreams()) == 0 {
		t.Fatal("expected at least one stream in the session")
	}
	if session.GetAvroSchema().GetSchema() == "" {
		t.Fatal("expected an AVRO schema on the session")
	}

	// The session must still be readable end to end: with no selected
	// fields the whole row is streamed back.
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := make(chan *storagepb.ReadRowsResponse)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer close(ch)
		if err := processStream(t, streamCtx, bqReadClient, session.GetStreams()[0].Name, ch); err != nil {
			t.Errorf("processStream failure: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		defer cancel()
		if err := processAvro(t, streamCtx, session.GetAvroSchema().GetSchema(), ch); err != nil {
			t.Errorf("error processing AVRO: %v", err)
		}
	}()
	wg.Wait()
}

// TestCreateReadSessionDefaultsToOneStream is a regression test for
// https://github.com/goccy/bigquery-emulator/issues/409: a
// CreateReadSession request with MaxStreamCount left at the zero default
// produced a session carrying zero streams, so the client could never read
// any rows. Real BigQuery picks a sensible default; the emulator caps at one
// stream, so an unset MaxStreamCount must yield one stream too.
func TestCreateReadSessionDefaultsToOneStream(t *testing.T) {
	const (
		project = "test"
		dataset = "dataset1"
		table   = "table_a"
	)
	ctx := context.Background()
	bqServer, err := server.New(server.TempStorage)
	if err != nil {
		t.Fatal(err)
	}
	if err := bqServer.Load(server.YAMLSource(filepath.Join("testdata", "data.yaml"))); err != nil {
		t.Fatal(err)
	}
	testServer := bqServer.TestServer()
	defer func() {
		testServer.Close()
		bqServer.Close()
	}()
	opts, err := testServer.GRPCClientOptions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	bqReadClient, err := bqStorage.NewBigQueryReadClient(ctx, opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer bqReadClient.Close()

	// MaxStreamCount intentionally omitted (zero value).
	req := &storagepb.CreateReadSessionRequest{
		Parent: fmt.Sprintf("projects/%s", project),
		ReadSession: &storagepb.ReadSession{
			Table: fmt.Sprintf("projects/%s/datasets/%s/tables/%s",
				project, dataset, table),
			DataFormat: storagepb.DataFormat_AVRO,
			ReadOptions: &storagepb.ReadSession_TableReadOptions{
				SelectedFields: outputColumns,
			},
		},
	}
	session, err := bqReadClient.CreateReadSession(ctx, req, rpcOpts)
	if err != nil {
		t.Fatalf("CreateReadSession: %v", err)
	}
	if got := len(session.GetStreams()); got != 1 {
		t.Fatalf("session has %d streams; want 1 (unset MaxStreamCount must default to one)", got)
	}
}

// TestStorageReadAndWriteBytesRoundTrip verifies that raw BYTES written via
// Storage Write API (and tabledata.insertAll) come back as exact raw bytes
// through Storage Read API (AVRO and ARROW) as well as jobs.query and
// jobs.insert dynamic destination tables.
func TestStorageReadAndWriteBytesRoundTrip(t *testing.T) {
	const (
		projectID = "test"
		datasetID = "storage_bytes_ds"
		tableID   = "events"
	)
	ctx := context.Background()
	bqServer, err := server.New(server.TempStorage)
	if err != nil {
		t.Fatal(err)
	}
	if err := bqServer.Load(
		server.StructSource(
			types.NewProject(
				projectID,
				types.NewDataset(
					datasetID,
					types.NewTable(
						tableID,
						[]*types.Column{
							types.NewColumn("row_num", types.INT64),
							types.NewColumn("int64_col", types.INT64),
							types.NewColumn("bytes_col", types.BYTES),
						},
						nil,
					),
				),
			),
		),
	); err != nil {
		t.Fatal(err)
	}
	testServer := bqServer.TestServer()
	defer func() {
		testServer.Close()
		bqServer.Close()
	}()

	grpcOpts, err := testServer.GRPCClientOptions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writeClient, err := managedwriter.NewClient(ctx, projectID, grpcOpts...)
	if err != nil {
		t.Fatal(err)
	}
	defer writeClient.Close()

	readClient, err := bqStorage.NewBigQueryReadClient(ctx, grpcOpts...)
	if err != nil {
		t.Fatal(err)
	}
	defer readClient.Close()

	bqClient, err := bigquery.NewClient(
		ctx,
		projectID,
		option.WithEndpoint(testServer.URL),
		option.WithoutAuthentication(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bqClient.Close()

	wantBytes := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07}
	wantB64 := base64.StdEncoding.EncodeToString(wantBytes)

	// Write row 1 (non-empty binary), row 2 (empty []byte{}), row 3 (NULL) via Storage Write API.
	m := &exampleproto.SampleData{}
	descriptorProto, err := adapt.NormalizeDescriptor(m.ProtoReflect().Descriptor())
	if err != nil {
		t.Fatalf("NormalizeDescriptor: %v", err)
	}
	fullTableName := fmt.Sprintf("projects/%s/datasets/%s/tables/%s", projectID, datasetID, tableID)
	stream, err := writeClient.NewManagedStream(
		ctx,
		managedwriter.WithType(managedwriter.DefaultStream),
		managedwriter.WithDestinationTable(fullTableName),
		managedwriter.WithSchemaDescriptor(descriptorProto),
	)
	if err != nil {
		t.Fatalf("NewManagedStream: %v", err)
	}
	defer stream.Close()

	row1, err := proto.Marshal(&exampleproto.SampleData{RowNum: proto.Int64(1), Int64Col: proto.Int64(1), BytesCol: wantBytes})
	if err != nil {
		t.Fatal(err)
	}
	row2, err := proto.Marshal(&exampleproto.SampleData{RowNum: proto.Int64(2), Int64Col: proto.Int64(2), BytesCol: []byte{}})
	if err != nil {
		t.Fatal(err)
	}
	row3, err := proto.Marshal(&exampleproto.SampleData{RowNum: proto.Int64(3), Int64Col: proto.Int64(3)})
	if err != nil {
		t.Fatal(err)
	}
	res, err := stream.AppendRows(ctx, [][]byte{row1, row2, row3})
	if err != nil {
		t.Fatalf("AppendRows: %v", err)
	}
	if _, err := res.GetResult(ctx); err != nil {
		t.Fatalf("AppendRows GetResult: %v", err)
	}

	// Verify jobs.query sees exact raw bytes and BYTE_LENGTH.
	it, err := bqClient.Query(fmt.Sprintf("SELECT int64_col, BYTE_LENGTH(bytes_col), bytes_col FROM `%s.%s` ORDER BY int64_col", datasetID, tableID)).Read(ctx)
	if err != nil {
		t.Fatalf("jobs.query: %v", err)
	}
	var qRows [][]bigquery.Value
	for {
		var r []bigquery.Value
		if err := it.Next(&r); err == iterator.Done {
			break
		} else if err != nil {
			t.Fatalf("jobs.query next: %v", err)
		}
		qRows = append(qRows, r)
	}
	if len(qRows) != 3 {
		t.Fatalf("jobs.query returned %d rows, want 3", len(qRows))
	}
	if gotLen, ok := qRows[0][1].(int64); !ok || gotLen != int64(len(wantBytes)) {
		t.Errorf("jobs.query row 1 BYTE_LENGTH = %v, want %d", qRows[0][1], len(wantBytes))
	}
	if got, ok := qRows[0][2].([]byte); !ok || !bytes.Equal(got, wantBytes) {
		t.Errorf("jobs.query row 1 bytes = %x, want %x", got, wantBytes)
	}

	// Verify jobs.insert dynamic destination table preserves single-base64 from Storage Write rows.
	status, jobBody := httpJSON(t, http.MethodPost,
		fmt.Sprintf("%s/bigquery/v2/projects/%s/jobs", testServer.URL, projectID),
		fmt.Sprintf(`{"jobReference":{"jobId":"job-storage-write-bytes"},"configuration":{"query":{"query":"SELECT bytes_col FROM %s.%s WHERE int64_col = 1","useLegacySql":false}}}`, datasetID, tableID),
		nil,
	)
	if status != http.StatusOK {
		t.Fatalf("jobs.insert status = %d, body = %v", status, jobBody)
	}
	cfg, ok := jobBody["configuration"].(map[string]any)
	if !ok {
		t.Fatalf("missing configuration: %v", jobBody)
	}
	qCfg, ok := cfg["query"].(map[string]any)
	if !ok {
		t.Fatalf("missing query config: %v", cfg)
	}
	dest, ok := qCfg["destinationTable"].(map[string]any)
	if !ok {
		t.Fatalf("missing destinationTable: %v", qCfg)
	}
	status, tdBody := httpJSON(t, http.MethodGet,
		fmt.Sprintf("%s/bigquery/v2/projects/%s/datasets/%s/tables/%s/data",
			testServer.URL, dest["projectId"], dest["datasetId"], dest["tableId"]),
		"", nil,
	)
	if status != http.StatusOK {
		t.Fatalf("tabledata.list status = %d, body = %v", status, tdBody)
	}
	if tdRows := queryRows(t, tdBody); len(tdRows) != 1 || tdRows[0][0] != wantB64 {
		t.Errorf("dynamic destination tabledata.list = %v, want [[%s]]", tdRows, wantB64)
	}

	// Verify Storage Read API (AVRO) returns raw bytes, not ASCII base64 text.
	t.Run("Storage Read AVRO", func(t *testing.T) {
		session, err := readClient.CreateReadSession(ctx, &storagepb.CreateReadSessionRequest{
			Parent: fmt.Sprintf("projects/%s", projectID),
			ReadSession: &storagepb.ReadSession{
				Table:      fullTableName,
				DataFormat: storagepb.DataFormat_AVRO,
				ReadOptions: &storagepb.ReadSession_TableReadOptions{
					SelectedFields: []string{"int64_col", "bytes_col"},
				},
			},
			MaxStreamCount: 1,
		}, rpcOpts)
		if err != nil {
			t.Fatalf("CreateReadSession AVRO: %v", err)
		}
		codec, err := goavro.NewCodec(session.GetAvroSchema().GetSchema())
		if err != nil {
			t.Fatalf("NewCodec: %v", err)
		}
		rowStream, err := readClient.ReadRows(ctx, &storagepb.ReadRowsRequest{
			ReadStream: session.GetStreams()[0].GetName(),
		}, rpcOpts)
		if err != nil {
			t.Fatalf("ReadRows AVRO: %v", err)
		}
		gotByID := map[int64]any{}
		for {
			resp, err := rowStream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("Recv AVRO: %v", err)
			}
			rawAvro := resp.GetAvroRows().GetSerializedBinaryRows()
			for len(rawAvro) > 0 {
				datum, rest, err := codec.NativeFromBinary(rawAvro)
				if err != nil {
					t.Fatalf("NativeFromBinary: %v", err)
				}
				rec, ok := datum.(map[string]any)
				if !ok {
					t.Fatalf("AVRO datum = %T (%#v), want map[string]any", datum, datum)
				}
				idUnion, ok := rec["int64_col"].(map[string]any)
				if !ok {
					t.Fatalf("AVRO int64_col = %T (%#v), want map[string]any", rec["int64_col"], rec["int64_col"])
				}
				id, ok := idUnion["long"].(int64)
				if !ok {
					t.Fatalf("AVRO int64_col.long = %T (%#v), want int64", idUnion["long"], idUnion["long"])
				}
				if rec["bytes_col"] == nil {
					gotByID[id] = nil
				} else {
					bUnion, ok := rec["bytes_col"].(map[string]any)
					if !ok {
						t.Fatalf("AVRO bytes_col = %T (%#v), want map[string]any", rec["bytes_col"], rec["bytes_col"])
					}
					b, ok := bUnion["bytes"].([]byte)
					if !ok {
						t.Fatalf("AVRO bytes_col.bytes = %T (%#v), want []byte", bUnion["bytes"], bUnion["bytes"])
					}
					gotByID[id] = b
				}
				rawAvro = rest
			}
		}
		if b, ok := gotByID[1].([]byte); !ok || !bytes.Equal(b, wantBytes) {
			t.Errorf("AVRO row 1 bytes_col = %#v, want %x", gotByID[1], wantBytes)
		}
		if b, ok := gotByID[2].([]byte); !ok || len(b) != 0 {
			t.Errorf("AVRO row 2 bytes_col = %#v, want empty []byte", gotByID[2])
		}
		if gotByID[3] != nil {
			t.Errorf("AVRO row 3 bytes_col = %#v, want nil", gotByID[3])
		}
	})

	// Verify Storage Read API (ARROW) returns raw bytes, not ASCII base64 text.
	t.Run("Storage Read ARROW", func(t *testing.T) {
		session, err := readClient.CreateReadSession(ctx, &storagepb.CreateReadSessionRequest{
			Parent: fmt.Sprintf("projects/%s", projectID),
			ReadSession: &storagepb.ReadSession{
				Table:      fullTableName,
				DataFormat: storagepb.DataFormat_ARROW,
				ReadOptions: &storagepb.ReadSession_TableReadOptions{
					SelectedFields: []string{"int64_col", "bytes_col"},
				},
			},
			MaxStreamCount: 1,
		}, rpcOpts)
		if err != nil {
			t.Fatalf("CreateReadSession ARROW: %v", err)
		}
		mem := memory.NewGoAllocator()
		schemaReader, err := ipc.NewReader(bytes.NewBuffer(session.GetArrowSchema().GetSerializedSchema()), ipc.WithAllocator(mem))
		if err != nil {
			t.Fatalf("ipc schema reader: %v", err)
		}
		aschema := schemaReader.Schema()
		schemaReader.Release()

		rowStream, err := readClient.ReadRows(ctx, &storagepb.ReadRowsRequest{
			ReadStream: session.GetStreams()[0].GetName(),
		}, rpcOpts)
		if err != nil {
			t.Fatalf("ReadRows ARROW: %v", err)
		}
		type arrowVal struct {
			isNull bool
			data   []byte
		}
		gotByID := map[int64]arrowVal{}
		for {
			resp, err := rowStream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("Recv ARROW: %v", err)
			}
			batchBytes := resp.GetArrowRecordBatch().GetSerializedRecordBatch()
			if len(batchBytes) == 0 {
				continue
			}
			r, err := ipc.NewReader(bytes.NewBuffer(batchBytes), ipc.WithAllocator(mem), ipc.WithSchema(aschema))
			if err != nil {
				t.Fatalf("ipc batch reader: %v", err)
			}
			for r.Next() {
				rec := r.Record()
				idCol, ok := rec.Column(0).(*array.Int64)
				if !ok {
					t.Fatalf("ARROW col 0 = %T, want *array.Int64", rec.Column(0))
				}
				bCol, ok := rec.Column(1).(*array.Binary)
				if !ok {
					t.Fatalf("ARROW col 1 = %T, want *array.Binary", rec.Column(1))
				}
				for i := 0; i < int(rec.NumRows()); i++ {
					id := idCol.Value(i)
					if bCol.IsNull(i) {
						gotByID[id] = arrowVal{isNull: true}
					} else {
						cp := append([]byte(nil), bCol.Value(i)...)
						gotByID[id] = arrowVal{data: cp}
					}
				}
			}
			r.Release()
		}
		if v := gotByID[1]; v.isNull || !bytes.Equal(v.data, wantBytes) {
			t.Errorf("ARROW row 1 bytes_col = %+v, want %x", v, wantBytes)
		}
		if v := gotByID[2]; v.isNull || len(v.data) != 0 {
			t.Errorf("ARROW row 2 bytes_col = %+v, want non-null empty", v)
		}
		if v := gotByID[3]; !v.isNull {
			t.Errorf("ARROW row 3 bytes_col = %+v, want null", v)
		}
	})
}
