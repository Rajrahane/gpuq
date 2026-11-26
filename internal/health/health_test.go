package health

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPrometheusUnhealthy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			t.Errorf("path = %s", r.URL.Path)
		}
		if got, want := r.URL.Query().Get("query"), Query("Hostname"); got != want {
			t.Errorf("query = %q, want %q", got, want)
		}
		io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[
			{"metric":{"Hostname":"gpu-02"},"value":[1700000000,"63"]},
			{"metric":{"other":"x"},"value":[1700000000,"1"]}]}}`)
	}))
	defer srv.Close()

	got, err := (&Prometheus{BaseURL: srv.URL}).Unhealthy(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got["gpu-02"] != "xid:63" {
		t.Errorf("got %v", got)
	}
}

func TestPrometheusErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()
	if _, err := (&Prometheus{BaseURL: srv.URL}).Unhealthy(context.Background()); err == nil {
		t.Error("expected error on HTTP 502")
	}
}

func TestStaticIsCopied(t *testing.T) {
	s := Static{"a": "x"}
	m, _ := s.Unhealthy(context.Background())
	m["b"] = "y"
	if len(s) != 1 {
		t.Error("Static must not leak its internal map")
	}
}
