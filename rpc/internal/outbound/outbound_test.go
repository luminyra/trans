package outbound

import (
	"context"
	"errors"
	"io"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type fakeStream struct {
	grpc.ClientStream
	err     error
	trailer metadata.MD
}

func (s fakeStream) Header() (metadata.MD, error) { return nil, s.err }
func (s fakeStream) SendMsg(any) error            { return s.err }
func (s fakeStream) RecvMsg(any) error            { return s.err }
func (s fakeStream) Trailer() metadata.MD         { return s.trailer }

func open(t *testing.T, s fakeStream) grpc.ClientStream {
	t.Helper()
	stream, err := Stream(t.Context(), &grpc.StreamDesc{}, nil, "/a.B/C", func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
		return s, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

func private(err error) bool {
	_, ok := err.(Error)
	return ok
}

func TestStream(t *testing.T) {
	failed := status.Error(codes.Internal, "private")
	marked := metadata.Pairs(PublicKey, "1")
	s := open(t, fakeStream{err: failed, trailer: marked})
	if _, err := s.Header(); !private(err) {
		t.Errorf("header error = %#v", err)
	}
	if err := s.SendMsg(nil); !private(err) {
		t.Errorf("send error = %#v", err)
	}
	if err := s.RecvMsg(nil); err != failed {
		t.Errorf("marked final status = %#v", err)
	}
	if err := open(t, fakeStream{err: failed}).RecvMsg(nil); !private(err) || status.Code(err) != codes.Internal {
		t.Errorf("unmarked final status = %#v", err)
	}
	ended := open(t, fakeStream{err: io.EOF})
	if ended.SendMsg(nil) != io.EOF || ended.RecvMsg(nil) != io.EOF {
		t.Error("io.EOF was replaced")
	}
	if md, err := open(t, fakeStream{}).Header(); md != nil || err != nil {
		t.Error("successful header changed")
	}
	refused := errors.New("refused")
	_, err := Stream(t.Context(), &grpc.StreamDesc{}, nil, "/a.B/C", func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
		return nil, refused
	})
	if !private(err) || !errors.Is(err, refused) {
		t.Errorf("setup error = %#v", err)
	}
}

func TestWrap(t *testing.T) {
	if Wrap(nil, nil) != nil {
		t.Fatal("wrapped nil")
	}
	forced := Error{Err: errors.New("token"), Public: codes.Unavailable}
	if Wrap(forced, nil) != error(forced) {
		t.Fatal("rewrapped a private error")
	}
}
