package pubsubsink

import (
	"context"
	"errors"
	"testing"

	"cloud.google.com/go/pubsub/v2"
	"github.com/arquivei/goduck/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const (
	testTopicID = "topic1"
)

func TestSink_Store(t *testing.T) {
	type args struct {
		ctx      context.Context
		messages []pipeline.SinkMessage
	}
	tests := []struct {
		name      string
		setupMock func(m *MockPubsubClientGateway)
		args      args
		wantErr   bool
	}{
		{
			name: "success - no messages",
			setupMock: func(m *MockPubsubClientGateway) {
				expectTopicPublishes(t, m, testTopicID, nil, "message1")
			},
			args: args{
				ctx: context.Background(),
				messages: []pipeline.SinkMessage{
					SinkMessage{
						Topic: testTopicID,
						Msg:   []byte("message1"),
					},
				},
			},
			wantErr: false,
		},
		{
			name: "success - MUlti messages with same topic",
			setupMock: func(m *MockPubsubClientGateway) {
				expectTopicPublishes(t, m, testTopicID, nil, "message1", "message2")
			},
			args: args{
				ctx: context.Background(),
				messages: []pipeline.SinkMessage{
					SinkMessage{
						Topic: testTopicID,
						Msg:   []byte("message1"),
					},
					SinkMessage{
						Topic: testTopicID,
						Msg:   []byte("message2"),
					},
				},
			},
			wantErr: false,
		},
		{
			name: "success - MUlti messages with multiple topics",
			setupMock: func(m *MockPubsubClientGateway) {
				expectTopicPublishes(t, m, testTopicID, nil, "message1", "message2")
				expectTopicPublishes(t, m, "topic2", nil, "message3")
			},
			args: args{
				ctx: context.Background(),
				messages: []pipeline.SinkMessage{
					SinkMessage{
						Topic: testTopicID,
						Msg:   []byte("message1"),
					},
					SinkMessage{
						Topic: "topic2",
						Msg:   []byte("message3"),
					},
					SinkMessage{
						Topic: testTopicID,
						Msg:   []byte("message2"),
					},
				},
			},
			wantErr: false,
		},
		{
			name: "success - no messages",
			setupMock: func(m *MockPubsubClientGateway) {
			},
			args: args{
				ctx:      context.Background(),
				messages: []pipeline.SinkMessage{},
			},
			wantErr: false,
		},
		{
			name: "error - topic does not exist",
			setupMock: func(m *MockPubsubClientGateway) {
				topic1 := newMockTopicGateway(t)
				m.EXPECT().Topic(testTopicID).Return(topic1).Once()

				topic1.EXPECT().Exists(context.Background()).Return(false, nil).Once()
			},
			args: args{
				ctx: context.Background(),
				messages: []pipeline.SinkMessage{
					SinkMessage{
						Topic: testTopicID,
						Msg:   []byte("message1"),
					},
				},
			},
			wantErr: true,
		},
		{
			name: "error - topic exists check fails",
			setupMock: func(m *MockPubsubClientGateway) {
				topic1 := newMockTopicGateway(t)
				m.EXPECT().Topic(testTopicID).Return(topic1).Once()

				topic1.EXPECT().Exists(context.Background()).Return(false, errors.New("error")).Once()
			},
			args: args{
				ctx: context.Background(),
				messages: []pipeline.SinkMessage{
					SinkMessage{
						Topic: testTopicID,
						Msg:   []byte("message1"),
					},
				},
			},
			wantErr: true,
		},
		{
			name: "error - publish fails",
			setupMock: func(m *MockPubsubClientGateway) {
				expectTopicPublishes(t, m, testTopicID, errors.New("error"), "message1", "message2")
			},
			args: args{
				ctx: context.Background(),
				messages: []pipeline.SinkMessage{
					SinkMessage{Topic: testTopicID, Msg: []byte("message1")},
					SinkMessage{Topic: testTopicID, Msg: []byte("message2")},
				},
			},
			wantErr: true,
		},
		{
			name: "error - invalid message type",
			setupMock: func(m *MockPubsubClientGateway) {
			},
			args: args{
				ctx: context.Background(),
				messages: []pipeline.SinkMessage{
					"bad msg type",
				},
			},
			wantErr: true,
		},
		{
			name: "error - empty topic",
			setupMock: func(m *MockPubsubClientGateway) {
			},
			args: args{
				ctx: context.Background(),
				messages: []pipeline.SinkMessage{
					SinkMessage{
						Topic: "",
						Msg:   []byte("message1"),
					},
				},
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gateway := NewMockPubsubClientGateway(t)
			if tt.setupMock != nil {
				tt.setupMock(gateway)
			}
			s := &Sink{
				pubsubClient: gateway,
			}
			if err := s.Store(tt.args.ctx, tt.args.messages...); (err != nil) != tt.wantErr {
				t.Errorf("Sink.Store() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func expectTopicPublishes(t *testing.T, gateway *MockPubsubClientGateway, topicID string, publishError error, messages ...string) {
	t.Helper()

	topic := newMockTopicGateway(t)
	gateway.EXPECT().Topic(topicID).Return(topic).Once()
	topic.EXPECT().Exists(context.Background()).Return(true, nil).Once()
	topic.EXPECT().Stop().Once()

	publishCalls := make([]*mock.Call, 0, len(messages))
	getCalls := make([]*mock.Call, 0, len(messages))
	for _, message := range messages {
		result := newMockPublishResult(t)
		publish := topic.EXPECT().Publish(context.Background(), &pubsub.Message{
			Data: []byte(message),
		}).Return(result).Once()
		publishCalls = append(publishCalls, publish)
		get := result.EXPECT().Get(context.Background()).Return(message, publishError).Once()
		getCalls = append(getCalls, get)
	}
	for _, get := range getCalls {
		get.NotBefore(publishCalls...)
	}
}

func TestStoreDoesNotPublishBeforeVerifyingEveryTopic(t *testing.T) {
	ctx := t.Context()
	gateway := NewMockPubsubClientGateway(t)
	valid := newMockTopicGateway(t)
	missing := newMockTopicGateway(t)

	gateway.EXPECT().Topic(testTopicID).Return(valid).Once()
	valid.EXPECT().Exists(ctx).Return(true, nil).Once()
	valid.EXPECT().Stop().Once()

	gateway.EXPECT().Topic("missing").Return(missing).Once()
	missing.EXPECT().Exists(ctx).Return(false, nil).Once()

	sink := &Sink{pubsubClient: gateway}
	err := sink.Store(ctx,
		SinkMessage{Topic: testTopicID, Msg: []byte("first")},
		SinkMessage{Topic: "missing", Msg: []byte("second")},
	)
	require.ErrorContains(t, err, "topic does not exist")
}

func TestStoreStopsQueueingWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	gateway := NewMockPubsubClientGateway(t)
	topic := newMockTopicGateway(t)
	result := newMockPublishResult(t)

	gateway.EXPECT().Topic(testTopicID).Return(topic).Once()
	topic.EXPECT().Exists(ctx).Return(true, nil).Once()
	topic.EXPECT().Publish(ctx, &pubsub.Message{Data: []byte("first")}).
		Run(func(context.Context, *pubsub.Message) { cancel() }).
		Return(result).Once()
	result.EXPECT().Get(ctx).Return("", context.Canceled).Once()
	topic.EXPECT().Stop().Once()

	sink := &Sink{pubsubClient: gateway}
	err := sink.Store(ctx,
		SinkMessage{Topic: testTopicID, Msg: []byte("first")},
		SinkMessage{Topic: testTopicID, Msg: []byte("second")},
	)
	require.ErrorIs(t, err, context.Canceled)
}

func TestMustNew(t *testing.T) {
	tests := []struct {
		name       string
		getGateway func(t *testing.T) PubsubClientGateway
		wantPanic  bool
	}{
		{
			name: "success",
			getGateway: func(t *testing.T) PubsubClientGateway {
				gateway := NewMockPubsubClientGateway(t)
				gateway.EXPECT().Close().Return(nil).Times(1)
				return gateway
			},
			wantPanic: false,
		},
		{
			name: "panics - nil gateway",
			getGateway: func(t *testing.T) PubsubClientGateway {
				return nil
			},
			wantPanic: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gateway := tt.getGateway(t)
			if tt.wantPanic {
				assert.Panics(t, func() {
					MustNew(gateway)
				})
				return
			}
			assert.NotPanics(t, func() {
				_, closeFunc := MustNew(gateway)
				closeFunc()
			})
		})
	}
}
