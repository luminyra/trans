package trans_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/veto"
)

var labels = dictionary{
	"veto/REQUIRED":         "为必填项",
	"veto/EMAIL":            "必须是邮箱",
	"veto/INVALID_TYPE":     "必须是{type}",
	"veto/INVALID_VALUE":    "值无效",
	"veto/type/number":      "数字",
	"veto/type/string":      "字符串",
	"veto/type/boolean":     "布尔值",
	"veto/type/object":      "对象",
	"veto/body":             "请求体",
	"veto/format/field":     "{field} {message}",
	"veto/format/labelled":  "{field}{message}",
	"veto/format/separator": "；",
	"field/email":           "邮箱",
	"field/items.sku":       "第 {position} 项的编号",
	"field/city":            "城市",
	"field/sku":             "SKU",
	"trans/INVALID_JSON":    "不是 JSON",
	"trans/INVALID_REQUEST": "请求无效",
}

func TestFieldLabels(t *testing.T) {
	required := func(path string) error { return veto.Field(path, "", veto.Required) }
	for _, tc := range []struct {
		err  error
		want string
	}{
		{veto.All(required("email"), required("name")), "邮箱为必填项；name 为必填项"},
		{required("items[2].sku"), "第 3 项的编号为必填项"},
		{required("address.city"), "城市为必填项"},
		// A label that ends in ASCII, and one that needs an index the path
		// does not have.
		{required("box.sku"), "SKU 为必填项"},
		{required("items.sku"), "SKU 为必填项"},
		{required("[2]"), "[2] 为必填项"},
		{veto.Check("", veto.Required), "为必填项"},
		{veto.All(required("email"), veto.Field("a", "x", veto.Email)), "邮箱为必填项；a 必须是邮箱"},
	} {
		got := trans.Public(trans.LocalizeError(labels, "zh", tc.err))
		if got.Message != tc.want {
			t.Errorf("%v: %q, want %q", tc.err, got.Message, tc.want)
		}
		validation, _ := errors.AsType[*veto.Error](tc.err)
		for _, v := range validation.Violations {
			if v.Field != "" && !strings.Contains(string(got.Details[0]), `"field":"`+v.Field+`"`) {
				t.Errorf("field changed: %s", got.Details[0])
			}
		}
	}
}

func TestLocalizeBodyErrors(t *testing.T) {
	type body struct {
		Count int      `json:"count"`
		Name  string   `json:"name"`
		OK    bool     `json:"ok"`
		Inner struct{} `json:"inner"`
		List  []int    `json:"list"`
		Small int8     `json:"small"`
	}
	for input, want := range map[string]string{
		`{"count":"x"}`: "count 必须是数字",
		`{"name":1}`:    "name 必须是字符串",
		`{"ok":1}`:      "ok 必须是布尔值",
		`{"inner":1}`:   "inner 必须是对象",
		`{"small":999}`: "small 值无效",
		`[]`:            "请求体必须是对象",
		`{`:             "不是 JSON",
		// Without a word for the type, the message stays English as a whole.
		`{"list":1}`: "list must be an array",
	} {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(input))
		r.Header.Set("Content-Type", "application/json")
		var v body
		err := trans.ReadJSON(r, &v)
		if got := trans.Public(trans.LocalizeError(labels, "zh", err)).Message; got != want {
			t.Errorf("%s: %q, want %q", input, got, want)
		}
	}
	invalid := errs.New("x", trans.Status(trans.InvalidArgument), errs.Public.Attr("request is invalid"))
	if got := trans.Public(trans.LocalizeError(labels, "zh", invalid)).Message; got != "请求无效" {
		t.Error(got)
	}
}

func TestMessages(t *testing.T) {
	const shop trans.Domain = "shop.example.com"
	declared := shop.Error(trans.NotFound, "ORDER_NOT_FOUND", "Order not found.", "id")
	plain := shop.Error(trans.Aborted, "BUSY", "Busy.")
	even := veto.NewRuleParams("EVEN", "must be even", map[string]any{"of": 2}, func(int) bool { return false })
	got := trans.Messages(declared, errs.Wrap(declared, "", trans.Params("shard", 1)), plain, even(1))
	want := map[string]map[string]any{
		"shop.example.com/ORDER_NOT_FOUND": {"id": 0, "shard": 1},
		"shop.example.com/BUSY":            {},
		"veto/EVEN":                        {"of": 2},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%v", got)
	}
	defer func() {
		if recover() == nil {
			t.Error("accepted an error that nothing translates")
		}
	}()
	trans.Messages(errors.New("x"))
}
