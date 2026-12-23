module github.com/luminyra/trans/examples/health

go 1.27

require (
	github.com/luminyra/trans/rpc v0.6.0
	google.golang.org/grpc v1.86.0
)

require (
	github.com/luminyra/coll v0.1.2 // indirect
	github.com/luminyra/conc v0.4.0 // indirect
	github.com/luminyra/disc v0.5.0 // indirect
	github.com/luminyra/errs v0.2.0 // indirect
	github.com/luminyra/fp v0.3.0 // indirect
	github.com/luminyra/resil v0.6.1 // indirect
	github.com/luminyra/trans v0.8.0 // indirect
	github.com/luminyra/veto v0.3.1 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261208174415-ec42e8b014cb // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/luminyra/trans => ../..

replace github.com/luminyra/trans/rpc => ../../rpc
