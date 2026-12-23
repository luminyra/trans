module github.com/luminyra/trans/examples/i18n

go 1.27

require (
	github.com/luminyra/errs v0.2.0
	github.com/luminyra/glot v0.1.0
	github.com/luminyra/trans v0.7.0
	github.com/luminyra/trans/rest v0.5.0
	github.com/luminyra/trans/rpc v0.7.2-0.20261223060524-e5569cbc9a4a
	google.golang.org/grpc v1.86.0
)

require (
	github.com/luminyra/coll v0.1.2 // indirect
	github.com/luminyra/conc v0.4.0 // indirect
	github.com/luminyra/disc v0.5.0 // indirect
	github.com/luminyra/fp v0.3.0 // indirect
	github.com/luminyra/resil v0.6.1 // indirect
	github.com/luminyra/veto v0.3.1 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261214173527-5f09e1c32006 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261208174415-ec42e8b014cb // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/luminyra/trans => ../..

replace github.com/luminyra/trans/rest => ../../rest

replace github.com/luminyra/trans/rpc => ../../rpc
