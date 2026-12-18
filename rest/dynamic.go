package rest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/luminyra/trans/rest/internal/fieldpath"
	"github.com/luminyra/trans/rpc/inproc"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
)

// DynamicService builds the browser bindings of a gRPC service from its
// descriptor at run time, for a gateway that forwards to services it was
// not compiled with. It reads the same method options as
// protoc-gen-go-trans: google.api.http, with its additional_bindings, body
// and response_body, and trans.v1.sse and trans.v1.ws. The bindings behave
// as the generated [Unary], [ServerStream], [ClientStream], [SSE] and
// [WebSocket] bindings do, and call the service through conn with
// dynamicpb messages.
//
// The descriptor may come from a descriptor set, as protodesc.NewFiles
// builds it from the output of buf build or protoc --descriptor_set_out,
// or from server reflection with [ReflectFiles]. ProtoJSON resolves
// google.protobuf.Any values against the files of the descriptor first,
// then against the types linked into the program.
//
// The service has no Install function: add it with [Gateway.Replace], so
// that a reload can replace it, or with [Gateway.Register] on a gateway
// created with a nil server. Its methods are also reachable over gRPC-Web
// when [Options.GRPCWeb] is set, including methods without HTTP options.
// conn must encode messages, as a *grpc.ClientConn does; the in-process
// connection of [Gateway.Conn] cannot carry dynamic messages.
func DynamicService(desc protoreflect.ServiceDescriptor, conn grpc.ClientConnInterface) (Service, error) {
	if desc == nil {
		return Service{}, errors.New("rest: DynamicService requires a descriptor")
	}
	files := new(protoregistry.Files)
	if err := registerFile(files, desc.ParentFile()); err != nil {
		return Service{}, fmt.Errorf("rest: %s: %w", desc.FullName(), err)
	}
	return dynamicService(desc, conn, newTypes(files))
}

// DynamicServices builds a [DynamicService] for each named service in
// files, or for every service in files when names is empty.
func DynamicServices(files *protoregistry.Files, conn grpc.ClientConnInterface, names ...string) ([]Service, error) {
	if files == nil {
		return nil, errors.New("rest: DynamicServices requires files")
	}
	types := newTypes(files)
	var descs []protoreflect.ServiceDescriptor
	if len(names) == 0 {
		files.RangeFiles(func(f protoreflect.FileDescriptor) bool {
			for i := range f.Services().Len() {
				descs = append(descs, f.Services().Get(i))
			}
			return true
		})
	}
	for _, name := range names {
		d, err := files.FindDescriptorByName(protoreflect.FullName(name))
		if err != nil {
			return nil, fmt.Errorf("rest: service %s: %w", name, err)
		}
		sd, ok := d.(protoreflect.ServiceDescriptor)
		if !ok {
			return nil, fmt.Errorf("rest: %s is not a service", name)
		}
		descs = append(descs, sd)
	}
	services := make([]Service, 0, len(descs))
	for _, sd := range descs {
		s, err := dynamicService(sd, conn, types)
		if err != nil {
			return nil, err
		}
		services = append(services, s)
	}
	return services, nil
}

// registerFile registers f and its imports, transitively, in files.
func registerFile(files *protoregistry.Files, f protoreflect.FileDescriptor) error {
	if _, err := files.FindFileByPath(f.Path()); err == nil {
		return nil
	}
	imports := f.Imports()
	for i := range imports.Len() {
		if err := registerFile(files, imports.Get(i).FileDescriptor); err != nil {
			return err
		}
	}
	return files.RegisterFile(f)
}

// dynamicTypes resolves Any types from the service's files, then from the
// types linked into the program.
type dynamicTypes struct{ files *dynamicpb.Types }

func newTypes(files *protoregistry.Files) typeResolver {
	return dynamicTypes{dynamicpb.NewTypes(files)}
}

func (t dynamicTypes) FindMessageByName(name protoreflect.FullName) (protoreflect.MessageType, error) {
	if mt, err := t.files.FindMessageByName(name); err == nil {
		return mt, nil
	}
	return protoregistry.GlobalTypes.FindMessageByName(name)
}

func (t dynamicTypes) FindMessageByURL(url string) (protoreflect.MessageType, error) {
	if mt, err := t.files.FindMessageByURL(url); err == nil {
		return mt, nil
	}
	return protoregistry.GlobalTypes.FindMessageByURL(url)
}

func (t dynamicTypes) FindExtensionByName(name protoreflect.FullName) (protoreflect.ExtensionType, error) {
	if xt, err := t.files.FindExtensionByName(name); err == nil {
		return xt, nil
	}
	return protoregistry.GlobalTypes.FindExtensionByName(name)
}

func (t dynamicTypes) FindExtensionByNumber(message protoreflect.FullName, field protoreflect.FieldNumber) (protoreflect.ExtensionType, error) {
	if xt, err := t.files.FindExtensionByNumber(message, field); err == nil {
		return xt, nil
	}
	return protoregistry.GlobalTypes.FindExtensionByNumber(message, field)
}

func dynamicService(desc protoreflect.ServiceDescriptor, conn grpc.ClientConnInterface, types typeResolver) (Service, error) {
	if c, ok := conn.(*grpc.ClientConn); conn == nil || ok && c == nil {
		return Service{}, fmt.Errorf("rest: %s requires a connection", desc.FullName())
	}
	if _, ok := conn.(*inproc.Conn); ok {
		return Service{}, fmt.Errorf("rest: %s cannot call the in-process connection with dynamic messages", desc.FullName())
	}
	s := Service{Name: string(desc.FullName()), conn: conn, methods: make(map[string]bool, desc.Methods().Len())}
	for i := range desc.Methods().Len() {
		m := desc.Methods().Get(i)
		s.methods[string(m.Name())] = !m.IsStreamingClient() && !m.IsStreamingServer()
		bindings, err := dynamicBindings(m, conn, types)
		if err != nil {
			return Service{}, fmt.Errorf("rest: %s: %w", m.FullName(), err)
		}
		s.Bindings = append(s.Bindings, bindings...)
	}
	return s, nil
}

// Field numbers of the method options that declare bindings.
const (
	httpOption      protowire.Number = 72295728 // google.api.http
	sseOption       protowire.Number = 55281    // trans.v1.sse
	webSocketOption protowire.Number = 55282    // trans.v1.ws
)

// methodOptions holds the binding options of one method.
type methodOptions struct {
	http      *annotations.HttpRule
	sse       *sseOptions
	webSocket *string // the path
}

// sseOptions mirrors trans.v1.SSEBinding, which rest cannot import.
type sseOptions struct{ path, idField, resumeField string }

// readMethodOptions reads the binding options from the wire form of the
// method's options, so that they are found whether or not the program
// links their extension types, and however the descriptor was built.
func readMethodOptions(m protoreflect.MethodDescriptor) (methodOptions, error) {
	var o methodOptions
	raw, err := proto.Marshal(m.Options())
	if err != nil {
		return o, err
	}
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return o, protowire.ParseError(n)
		}
		raw = raw[n:]
		var value []byte
		if typ == protowire.BytesType {
			value, n = protowire.ConsumeBytes(raw)
		} else {
			n = protowire.ConsumeFieldValue(num, typ, raw)
		}
		if n < 0 {
			return o, protowire.ParseError(n)
		}
		raw = raw[n:]
		if typ != protowire.BytesType {
			continue
		}
		// A message field that occurs more than once is merged.
		switch num {
		case httpOption:
			if o.http == nil {
				o.http = new(annotations.HttpRule)
			}
			if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(value, o.http); err != nil {
				return o, fmt.Errorf("google.api.http: %w", err)
			}
		case sseOption:
			if o.sse == nil {
				o.sse = new(sseOptions)
			}
			if err := readStrings(value, &o.sse.path, &o.sse.idField, &o.sse.resumeField); err != nil {
				return o, fmt.Errorf("trans.v1.sse: %w", err)
			}
		case webSocketOption:
			if o.webSocket == nil {
				o.webSocket = new(string)
			}
			if err := readStrings(value, o.webSocket); err != nil {
				return o, fmt.Errorf("trans.v1.ws: %w", err)
			}
		}
	}
	return o, nil
}

// readStrings reads the string fields numbered 1, 2 and so on of a message
// into dst, ignoring other fields.
func readStrings(raw []byte, dst ...*string) error {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return protowire.ParseError(n)
		}
		raw = raw[n:]
		if typ == protowire.BytesType && num >= 1 && int(num) <= len(dst) {
			var value []byte
			value, n = protowire.ConsumeBytes(raw)
			if n >= 0 {
				*dst[num-1] = string(value)
			}
		} else {
			n = protowire.ConsumeFieldValue(num, typ, raw)
		}
		if n < 0 {
			return protowire.ParseError(n)
		}
		raw = raw[n:]
	}
	return nil
}

// dynamicBindings returns the bindings that the options of m declare,
// checked as protoc-gen-go-trans checks them.
func dynamicBindings(m protoreflect.MethodDescriptor, conn grpc.ClientConnInterface, types typeResolver) ([]Binding, error) {
	o, err := readMethodOptions(m)
	if err != nil {
		return nil, err
	}
	clientStreams, serverStreams := m.IsStreamingClient(), m.IsStreamingServer()
	method := "/" + string(m.Parent().FullName()) + "/" + string(m.Name())
	inType, outType := dynamicpb.NewMessageType(m.Input()), dynamicpb.NewMessageType(m.Output())
	newRequest := func() proto.Message { return inType.New().Interface() }
	newResponse := func() proto.Message { return outType.New().Interface() }
	streamDesc := &grpc.StreamDesc{StreamName: string(m.Name()), ClientStreams: clientStreams, ServerStreams: serverStreams}
	static := []grpc.CallOption{grpc.StaticMethod()}
	open := func(ctx context.Context) (grpc.ClientStream, error) {
		return conn.NewStream(ctx, streamDesc, method, static...)
	}
	openWith := func(ctx context.Context, req proto.Message) (grpc.ClientStream, error) {
		stream, err := open(ctx)
		if err != nil {
			return nil, err
		}
		if err := stream.SendMsg(req); err != nil {
			return nil, err
		}
		if err := stream.CloseSend(); err != nil {
			return nil, err
		}
		return stream, nil
	}

	var bindings []Binding
	if o.http != nil {
		if clientStreams && serverStreams {
			return nil, errors.New("google.api.http cannot bind a bidirectional RPC; use trans.v1.ws")
		}
		rules := append([]*annotations.HttpRule{o.http}, o.http.GetAdditionalBindings()...)
		for i, rule := range rules {
			if i > 0 && len(rule.GetAdditionalBindings()) > 0 {
				return nil, errors.New("nested google.api.http additional_bindings are invalid")
			}
			pattern, err := httpPattern(rule)
			if err != nil {
				return nil, err
			}
			var opts []HTTPOption
			if rule.GetBody() != "" {
				opts = append(opts, Body(rule.GetBody()))
			}
			if rule.GetResponseBody() != "" {
				opts = append(opts, ResponseBody(rule.GetResponseBody()))
			}
			var b Binding
			switch {
			case serverStreams:
				b = serverStreamBinding(pattern, opts, m.Input(), m.Output(), types, newRequest, newResponse, openWith)
			case clientStreams:
				b = clientStreamBinding(pattern, opts, m.Input(), m.Output(), types, newRequest, newResponse, open)
			default:
				b = unaryBinding(pattern, opts, m.Input(), m.Output(), types, newRequest,
					func(ctx context.Context, req proto.Message, opts []grpc.CallOption) (proto.Message, error) {
						resp := newResponse()
						return resp, conn.Invoke(ctx, method, req, resp, append(opts, grpc.StaticMethod())...)
					})
			}
			bindings = append(bindings, b)
		}
	}
	switch {
	case o.sse != nil && o.webSocket != nil:
		return nil, errors.New("choose one of trans.v1.sse and trans.v1.ws")
	case o.sse != nil:
		if clientStreams || !serverStreams {
			return nil, errors.New("trans.v1.sse requires a server-streaming RPC")
		}
		var eventID func(proto.Message) string
		if o.sse.idField != "" {
			fields := fieldpath.Lookup(m.Output(), o.sse.idField)
			if len(fields) != 1 || fields[0].Kind() != protoreflect.StringKind || fields[0].IsList() {
				return nil, fmt.Errorf("id_field: %s.%s must be a singular string field", m.Output().FullName(), o.sse.idField)
			}
			field := fields[0]
			eventID = func(msg proto.Message) string { return msg.ProtoReflect().Get(field).String() }
		}
		var opts []HTTPOption
		if o.sse.resumeField != "" {
			fields := fieldpath.Lookup(m.Input(), o.sse.resumeField)
			if last := len(fields) - 1; last < 0 || fields[last].Kind() != protoreflect.StringKind || fields[last].IsList() || fields[last].IsMap() {
				return nil, fmt.Errorf("resume_field: %s.%s must be a singular string field", m.Input().FullName(), o.sse.resumeField)
			}
			opts = append(opts, Resume(o.sse.resumeField))
		}
		bindings = append(bindings, sseBinding("GET "+o.sse.path, m.Input(), types, newRequest, newResponse, openWith, eventID, opts))
	case o.webSocket != nil:
		if !clientStreams || !serverStreams {
			return nil, errors.New("trans.v1.ws requires a bidirectional RPC")
		}
		if strings.Contains(*o.webSocket, "*") {
			return nil, fmt.Errorf("unsupported variable in WebSocket route %q", *o.webSocket)
		}
		bindings = append(bindings, webSocketBinding("GET "+*o.webSocket, types, newRequest, newResponse, open))
	}
	for _, b := range bindings {
		if b.err != nil {
			return nil, fmt.Errorf("%s: %w", strings.TrimSpace(b.method+" "+b.path), b.err)
		}
	}
	return bindings, nil
}

// httpPattern returns the "METHOD /path" pattern of one google.api.http rule.
func httpPattern(rule *annotations.HttpRule) (string, error) {
	var method, path string
	switch p := rule.GetPattern().(type) {
	case *annotations.HttpRule_Get:
		method, path = http.MethodGet, p.Get
	case *annotations.HttpRule_Put:
		method, path = http.MethodPut, p.Put
	case *annotations.HttpRule_Post:
		method, path = http.MethodPost, p.Post
	case *annotations.HttpRule_Delete:
		method, path = http.MethodDelete, p.Delete
	case *annotations.HttpRule_Patch:
		method, path = http.MethodPatch, p.Patch
	case *annotations.HttpRule_Custom:
		method, path = p.Custom.GetKind(), p.Custom.GetPath()
		switch {
		case method == "*":
			return "", errors.New(`custom HTTP method "*" is not supported; declare each method`)
		case !validMethod(method):
			return "", fmt.Errorf("invalid custom HTTP method %q", method)
		case method != strings.ToUpper(method):
			return "", fmt.Errorf("custom HTTP method %q must be uppercase", method)
		}
	default:
		return "", errors.New("missing google.api.http pattern")
	}
	return method + " " + path, nil
}

// validMethod reports whether method is an HTTP token, as net/http requires.
func validMethod(method string) bool {
	if method == "" {
		return false
	}
	for i := range len(method) {
		c := method[i]
		if c <= ' ' || c >= 0x7f || strings.IndexByte(`()<>@,;:\"/[]?={}`, c) >= 0 {
			return false
		}
	}
	return true
}
