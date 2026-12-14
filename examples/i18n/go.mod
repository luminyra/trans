module github.com/luminyra/trans/examples/i18n

go 1.27

require (
	github.com/luminyra/errs v0.2.0
	github.com/luminyra/glot v0.1.0
	github.com/luminyra/trans v0.5.0
	github.com/luminyra/trans/rest v0.3.0
	github.com/luminyra/trans/rpc v0.4.0
	google.golang.org/grpc v1.85.0
)

require (
	github.com/luminyra/coll v0.1.2 // indirect
	github.com/luminyra/conc v0.3.0 // indirect
	github.com/luminyra/disc v0.3.0 // indirect
	github.com/luminyra/fp v0.3.0 // indirect
	github.com/luminyra/resil v0.5.0 // indirect
	github.com/luminyra/veto v0.3.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/luminyra/trans => ../..

replace github.com/luminyra/trans/rest => ../../rest

replace github.com/luminyra/trans/rpc => ../../rpc
