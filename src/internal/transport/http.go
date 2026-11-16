package transport
import "net/http"

type RoundTripper struct {
	Faults *Faults
	Base   http.RoundTripper // nil = http.DefaultTransport
}

func (t *RoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	n := int(req.ContentLength)
	if n < 0 {
		n = 0
	}
	if err := t.Faults.before(req.URL.Host, n); err != nil {
		return nil, err
	}
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(req)
}