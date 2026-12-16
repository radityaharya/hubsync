//go:build integration

package tlscheck

import (
	"crypto/x509"
	"time"
)

// ago and ahead return a time that many hours before or after now.
func ago(hours int) time.Time   { return time.Now().Add(-time.Duration(hours) * time.Hour) }
func ahead(hours int) time.Time { return time.Now().Add(time.Duration(hours) * time.Hour) }

func x509Pool(a *authority) *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(a.cert)
	return p
}
