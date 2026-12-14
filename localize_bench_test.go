package trans_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/luminyra/trans"
	"github.com/luminyra/veto"
)

func BenchmarkLocalize(b *testing.B) {
	ok := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Accept-Language", "zh-CN,zh;q=0.9")
	w := httptest.NewRecorder()
	b.Run("Request", func(b *testing.B) {
		h := trans.Localize(zh)(ok)
		b.ReportAllocs()
		for b.Loop() {
			w.Header().Del("Vary")
			h.ServeHTTP(w, r)
		}
	})
	b.Run("ValidationError", func(b *testing.B) {
		err := veto.All(veto.Field("name", "", veto.Required), veto.Field("password", "a", veto.MinRunes(8)))
		b.ReportAllocs()
		for b.Loop() {
			trans.LocalizeError(zh, "zh", err)
		}
	})
}
