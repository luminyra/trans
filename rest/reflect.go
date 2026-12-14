package rest

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// ReflectFiles asks the server at conn for the files that define services,
// and every file they import, with gRPC server reflection
// (grpc.reflection.v1). With no services it fetches every service the
// server lists, except the reflection service itself. Pass the result to
// [DynamicServices].
//
// The server must register reflection, as reflection.Register does in
// grpc-go. Descriptors are fetched once; call ReflectFiles again to pick up
// a new version of the server's contract.
func ReflectFiles(ctx context.Context, conn grpc.ClientConnInterface, services ...string) (*protoregistry.Files, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // Ends the stream.
	stream, err := reflectionpb.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		return nil, fmt.Errorf("rest: reflection: %w", err)
	}
	ask := func(req *reflectionpb.ServerReflectionRequest) (*reflectionpb.ServerReflectionResponse, error) {
		if err := stream.Send(req); err != nil {
			return nil, err
		}
		resp, err := stream.Recv()
		if err != nil {
			return nil, err
		}
		if e := resp.GetErrorResponse(); e != nil {
			return nil, status.Error(codes.Code(e.GetErrorCode()), e.GetErrorMessage())
		}
		return resp, nil
	}
	if len(services) == 0 {
		resp, err := ask(&reflectionpb.ServerReflectionRequest{MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{}})
		if err != nil {
			return nil, fmt.Errorf("rest: reflection: list services: %w", err)
		}
		for _, s := range resp.GetListServicesResponse().GetService() {
			if !strings.HasPrefix(s.GetName(), "grpc.reflection.") {
				services = append(services, s.GetName())
			}
		}
	}

	files := make(map[string]*descriptorpb.FileDescriptorProto)
	var order []string // in the order received, for stable errors
	add := func(resp *reflectionpb.ServerReflectionResponse) error {
		for _, raw := range resp.GetFileDescriptorResponse().GetFileDescriptorProto() {
			f := new(descriptorpb.FileDescriptorProto)
			if err := proto.Unmarshal(raw, f); err != nil {
				return err
			}
			if _, ok := files[f.GetName()]; !ok {
				files[f.GetName()] = f
				order = append(order, f.GetName())
			}
		}
		return nil
	}
	for _, name := range services {
		resp, err := ask(&reflectionpb.ServerReflectionRequest{MessageRequest: &reflectionpb.ServerReflectionRequest_FileContainingSymbol{FileContainingSymbol: name}})
		if err == nil {
			err = add(resp)
		}
		if err != nil {
			return nil, fmt.Errorf("rest: reflection: service %s: %w", name, err)
		}
	}
	// A server may omit imports it sent earlier on the stream, or all of
	// them; ask for each missing one by name.
	for i := 0; i < len(order); i++ {
		for _, dep := range files[order[i]].GetDependency() {
			if _, ok := files[dep]; ok {
				continue
			}
			resp, err := ask(&reflectionpb.ServerReflectionRequest{MessageRequest: &reflectionpb.ServerReflectionRequest_FileByFilename{FileByFilename: dep}})
			if err == nil {
				err = add(resp)
			}
			if err == nil {
				if _, ok := files[dep]; !ok {
					err = errors.New("not sent")
				}
			}
			if err != nil {
				return nil, fmt.Errorf("rest: reflection: file %s: %w", dep, err)
			}
		}
	}
	set := &descriptorpb.FileDescriptorSet{File: make([]*descriptorpb.FileDescriptorProto, 0, len(order))}
	for _, name := range order {
		set.File = append(set.File, files[name])
	}
	registry, err := protodesc.NewFiles(set)
	if err != nil {
		return nil, fmt.Errorf("rest: reflection: %w", err)
	}
	return registry, nil
}
