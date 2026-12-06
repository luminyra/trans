package main

import (
	"strconv"

	"google.golang.org/protobuf/compiler/protogen"
)

const (
	grpcPkg   protogen.GoImportPath = "google.golang.org/grpc"
	errorsPkg protogen.GoImportPath = "errors"
	transPkg  protogen.GoImportPath = "github.com/luminyra/trans"
)

func emitService(g *protogen.GeneratedFile, service *protogen.Service, bindings []binding) {
	fn := "Register" + service.GoName + "Trans"
	g.P()
	g.P("// ", fn, " registers ", service.Desc.FullName(), " and its declared HTTP bindings.")
	g.P("func ", fn, "(gw *", transPkg.Ident("Gateway"), ", impl ", service.GoName, "Server) error {")
	g.P("if impl == nil { return ", errorsPkg.Ident("New"), "(", strconv.Quote("trans: nil implementation for "+string(service.Desc.FullName())), ") }")
	if len(bindings) > 0 {
		g.P("client := New", service.GoName, "Client(gw.Conn())")
	}
	g.P("return gw.Register(", transPkg.Ident("Service"), "{")
	g.P("Name: ", strconv.Quote(string(service.Desc.FullName())), ",")
	g.P("Install: func(s ", grpcPkg.Ident("ServiceRegistrar"), ") { Register", service.GoName, "Server(s, impl) },")
	if len(bindings) > 0 {
		g.P("Bindings: []", transPkg.Ident("Binding"), "{")
		for _, b := range bindings {
			emitBinding(g, b)
		}
		g.P("},")
	}
	g.P("})")
	g.P("}")
}

func emitBinding(g *protogen.GeneratedFile, b binding) {
	for _, r := range b.http {
		fn := "Unary"
		switch {
		case b.method.Desc.IsStreamingServer():
			fn = "ServerStream"
		case b.method.Desc.IsStreamingClient():
			fn = "ClientStream"
		}
		args := []any{transPkg.Ident(fn), "(", strconv.Quote(r.method + " " + r.path), ", client.", b.method.GoName}
		if r.body != "" {
			args = append(args, ", ", transPkg.Ident("Body"), "(", strconv.Quote(r.body), ")")
		}
		if r.responseBody != "" {
			args = append(args, ", ", transPkg.Ident("ResponseBody"), "(", strconv.Quote(r.responseBody), ")")
		}
		g.P(append(args, "),")...)
	}
	switch {
	case b.sse != nil:
		eventID := "nil"
		if b.id != nil {
			getter, _ := b.id.MethodName("Get")
			eventID = "(*" + g.QualifiedGoIdent(b.method.Output.GoIdent) + ")." + getter
		}
		args := []any{transPkg.Ident("SSE"), "(", strconv.Quote("GET " + b.sse.Path), ", client.", b.method.GoName, ", ", eventID}
		if b.sse.ResumeField != "" {
			args = append(args, ", ", transPkg.Ident("Resume"), "(", strconv.Quote(b.sse.ResumeField), ")")
		}
		g.P(append(args, "),")...)
	case b.ws != nil:
		g.P(transPkg.Ident("WebSocket"), "(", strconv.Quote("GET "+b.ws.Path), ", client.", b.method.GoName, "),")
	}
}
