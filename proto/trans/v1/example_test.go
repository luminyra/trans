package transv1_test

import (
	"fmt"

	transv1 "github.com/luminyra/trans/proto/trans/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

func ExampleAccess() {
	options := &descriptorpb.MethodOptions{}
	proto.SetExtension(options, transv1.E_Access, &transv1.Access{Scopes: []string{"orders.read"}})
	rule := proto.GetExtension(options, transv1.E_Access).(*transv1.Access)
	fmt.Println(transv1.E_Access.Field, rule.GetPublic(), rule.GetScopes())
	// Output: 55283 false [orders.read]
}
