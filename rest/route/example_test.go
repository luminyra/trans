package route_test

import (
	"fmt"
	"log"

	"github.com/luminyra/trans/rest/route"
)

// ExampleCompile matches a request path against a template and reads its
// variables.
func ExampleCompile() {
	tpl, err := route.Compile("/v1/{name=shelves/*}/books/{book}")
	if err != nil {
		log.Fatal(err)
	}
	vars, ok := tpl.Match("/v1/shelves/1/books/42")
	fmt.Println(ok, vars["name"], vars["book"])
	// Output: true shelves/1 42
}
