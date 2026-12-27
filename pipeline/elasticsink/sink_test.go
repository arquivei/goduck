package elasticsink

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/arquivei/goduck/pipeline"

	"github.com/arquivei/foundationkit/errors"
	"github.com/olivere/elastic/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const (
	testDocumentID = "ID1"
	testIndex      = "index1"
)

func TestAddBulk(t *testing.T) {
	tests := []struct {
		name          string
		httpHandler   *mockServer
		input         []pipeline.SinkMessage
		expectedError string
	}{
		{
			name: "Success - Simple",
			httpHandler: func() *mockServer {
				server := new(mockServer)
				server.On(
					"ServeHTTP",
					"/_bulk",
					`{"index":{"_id":"ID1","_index":"index1"}}
{"a":2,"b":3}
{"index":{"_id":"ID2","_index":"index1"}}
{"a":4,"b":4}
{"index":{"_id":"ID3","_index":"index2"}}
{"a":5,"b":6}`,
				).Once().Return(
					`{"took":80,"errors":false,"items":[{"index":{"_index":"index1","_type":"_doc","_id":"ID1","_version":1,"result":"created","_shards":{"total":2,"successful":1,"failed":0},"_seq_no":0,"_primary_term":1,"status":201}},{"index":{"_index":"index1","_type":"_doc","_id":"ID2","_version":1,"result":"created","_shards":{"total":2,"successful":1,"failed":0},"_seq_no":1,"_primary_term":1,"status":201}},{"index":{"_index":"index2","_type":"_doc","_id":"ID3","_version":1,"result":"created","_shards":{"total":2,"successful":1,"failed":0},"_seq_no":0,"_primary_term":1,"status":201}}]}`,
					201,
				)

				return server
			}(),
			input: []pipeline.SinkMessage{
				IndexMessage{
					ID:    testDocumentID,
					Index: testIndex,
					Document: map[string]interface{}{
						"a": 2,
						"b": 3,
					},
				},
				IndexMessage{
					ID:    "ID2",
					Index: testIndex,
					Document: map[string]interface{}{
						"a": 4,
						"b": 4,
					},
				},
				IndexMessage{
					ID:    "ID3",
					Index: "index2",
					Document: map[string]interface{}{
						"a": 5,
						"b": 6,
					},
				},
			},
			expectedError: "",
		},
		{
			name: "Success - Delete",
			httpHandler: func() *mockServer {
				server := new(mockServer)
				server.On(
					"ServeHTTP",
					"/_bulk",
					`{"delete":{"_id":"ID1","_index":"index1"}}
{"delete":{"_id":"ID2","_index":"index1"}}
{"delete":{"_id":"ID3","_index":"index2"}}`,
				).Once().Return(
					`{"took":80,"errors":false,"items":[{"index":{"_index":"index1","_type":"_doc","_id":"ID1","_version":1,"result":"created","_shards":{"total":2,"successful":1,"failed":0},"_seq_no":0,"_primary_term":1,"status":201}},{"index":{"_index":"index1","_type":"_doc","_id":"ID2","_version":1,"result":"created","_shards":{"total":2,"successful":1,"failed":0},"_seq_no":1,"_primary_term":1,"status":201}},{"index":{"_index":"index2","_type":"_doc","_id":"ID3","_version":1,"result":"created","_shards":{"total":2,"successful":1,"failed":0},"_seq_no":0,"_primary_term":1,"status":201}}]}`,
					201,
				)

				return server
			}(),
			input: []pipeline.SinkMessage{
				DeleteMessage{
					ID:    testDocumentID,
					Index: testIndex,
				},
				DeleteMessage{
					ID:    "ID2",
					Index: testIndex,
				},
				DeleteMessage{
					ID:    "ID3",
					Index: "index2",
				},
			},
			expectedError: "",
		},

		{
			name: "Error - No ID",
			httpHandler: func() *mockServer {
				server := new(mockServer)
				return server
			}(),
			input: []pipeline.SinkMessage{
				IndexMessage{
					Index: "Index",
					Document: map[string]interface{}{
						"a": 2,
						"b": 3,
					},
				},
			},
			expectedError: "mandatory ID",
		},
		{
			name: "Error - No Index",
			httpHandler: func() *mockServer {
				server := new(mockServer)
				return server
			}(),
			input: []pipeline.SinkMessage{
				IndexMessage{
					ID: testDocumentID,
					Document: map[string]interface{}{
						"a": 2,
						"b": 3,
					},
				},
			},
			expectedError: "mandatory Index",
		},
		{
			name: "Error - invalid mapping",
			httpHandler: func() *mockServer {
				server := new(mockServer)
				server.On(
					"ServeHTTP",
					"/_bulk",
					`{"index":{"_id":"ID1","_index":"index1"}}
{"Value":"potato"}`,
				).Once().Return(
					`{"took":1,"errors":true,"items":[{"index":{"_index":"index1","_id":"ID1","status":400,"error":{"type":"mapper_parsing_exception","reason":"failed to parse field [Value] of type [double]","caused_by":{"type":"number_format_exception","reason":"For input string: \"potato\""}}}}]}`,
					200,
				)

				return server
			}(),
			input: []pipeline.SinkMessage{
				IndexMessage{
					ID:    testDocumentID,
					Index: testIndex,
					Document: map[string]interface{}{
						"Value": "potato",
					},
				},
			},
			expectedError: "some items failed to be stored",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sink := newTestSink(t, test.httpHandler)
			err := sink.Store(context.Background(), test.input...)

			if test.expectedError != "" {
				assert.EqualError(t, errors.GetRootError(err), test.expectedError)
			} else {
				assert.NoError(t, err)
			}
			test.httpHandler.AssertExpectations(t)
		})
	}
}

func newTestSink(t *testing.T, handler *mockServer, options ...Option) pipeline.Sink {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := elastic.NewSimpleClient(
		elastic.SetURL(server.URL),
		elastic.SetHttpClient(server.Client()),
	)
	require.NoError(t, err)
	return MustNew(client, options...)
}

func TestMaxBulkActions(t *testing.T) {
	const (
		ok    = `{"errors":false}`
		index = `{"index":{"_id":"ID1","_index":"index1"}}
{"a":1}`
		remove = `{"delete":{"_id":"old","_index":"index1"}}`
	)
	input := []pipeline.SinkMessage{
		IndexMessage{ID: testDocumentID, Index: testIndex, Document: map[string]int{"a": 1}},
		DeleteMessage{ID: "old", Index: testIndex},
		IndexMessage{ID: testDocumentID, Index: testIndex, Document: map[string]int{"a": 1}},
	}

	t.Run("mixed actions and partial final batch", func(t *testing.T) {
		server := new(mockServer)
		mock.InOrder(
			server.On("ServeHTTP", "/_bulk", index+"\n"+remove).Once().Return(ok, http.StatusOK),
			server.On("ServeHTTP", "/_bulk", index).Once().Return(ok, http.StatusOK),
		)
		sink := newTestSink(t, server, WithMaxBulkActions(2))
		require.NoError(t, sink.Store(t.Context(), input...))
		server.AssertExpectations(t)
	})

	t.Run("ignored delete error does not stop later batches", func(t *testing.T) {
		server := new(mockServer)
		missing := `{"errors":true,"items":[{"delete":{"status":404,"error":{"type":"index_not_found_exception"}}}]}`
		mock.InOrder(
			server.On("ServeHTTP", "/_bulk", remove).Once().Return(missing, http.StatusOK),
			server.On("ServeHTTP", "/_bulk", index).Once().Return(ok, http.StatusOK),
		)
		sink := newTestSink(t, server, WithMaxBulkActions(1), WithIgnoreIndexNotFoundOnDelete())
		require.NoError(t, sink.Store(t.Context(), input[1:]...))
		server.AssertExpectations(t)
	})

	t.Run("stop at the first failed batch", func(t *testing.T) {
		server := new(mockServer)
		failure := `{"errors":true,"items":[{"delete":{"status":400,"error":{"type":"bad_request"}}}]}`
		mock.InOrder(
			server.On("ServeHTTP", "/_bulk", index).Once().Return(ok, http.StatusOK),
			server.On("ServeHTTP", "/_bulk", remove).Once().Return(failure, http.StatusOK),
		)
		sink := newTestSink(t, server, WithMaxBulkActions(1))
		err := sink.Store(t.Context(), input...)
		require.EqualError(t, errors.GetRootError(err), "some items failed to be stored")
		assert.Equal(t, errors.SeverityRuntime, errors.GetSeverity(err))
		server.AssertNumberOfCalls(t, "ServeHTTP", 2)
	})

	t.Run("validate all messages before sending", func(t *testing.T) {
		server := new(mockServer)
		sink := newTestSink(t, server, WithMaxBulkActions(1))
		err := sink.Store(t.Context(), input[0], DeleteMessage{Index: testIndex})
		require.EqualError(t, errors.GetRootError(err), "mandatory ID")
		assert.Equal(t, errors.SeverityInput, errors.GetSeverity(err))
		server.AssertNumberOfCalls(t, "ServeHTTP", 0)
	})

	t.Run("canceled context", func(t *testing.T) {
		server := new(mockServer)
		sink := newTestSink(t, server, WithMaxBulkActions(1))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, sink.Store(ctx, input...), context.Canceled)
		server.AssertNumberOfCalls(t, "ServeHTTP", 0)
	})

	t.Run("invalid limit", func(t *testing.T) {
		for _, n := range []int{0, -1} {
			assert.Panics(t, func() { newTestSink(t, new(mockServer), WithMaxBulkActions(n)) })
		}
	})
}

type mockServer struct {
	mock.Mock
}

func (s *mockServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	lines := []string{}
	// marshall and unmarshall each line so that the keys become sorted
	decoder := json.NewDecoder(r.Body)
	for {
		jsonObject := map[string]interface{}{}
		err := decoder.Decode(&jsonObject)
		if err == io.EOF {
			break
		}
		line, err := json.Marshal(jsonObject)
		if err == io.EOF {
			break
		}
		if err != nil {
			panic(err)
		}
		lines = append(lines, string(line))
	}

	request := strings.Join(lines, "\n")

	args := s.Called(r.URL.Path, request)
	result := args.String(0)
	httpCode := args.Int(1)
	w.WriteHeader(httpCode)
	_, err := w.Write([]byte(result))
	if err != nil {
		panic(err)
	}
}
