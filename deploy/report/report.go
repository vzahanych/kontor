// Package report holds what the programs share that test a runtime package in
// an environment: the lines that they print, and the reading of what a
// process sent from the stores, which a service never does.
package report

import (
	"crypto/tls"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"kontor/runtime/identity"
)

const (
	prometheus = "prometheus.kontor-platform.svc"
	jaeger     = "jaeger.kontor-platform.svc"
	loki       = "loki.kontor-platform.svc"
	timeout    = 30 * time.Second
)

var failed bool

// Expect prints the line of a check, with the error of a check that failed.
func Expect(description string, err error) {
	if err != nil {
		fmt.Printf("FAIL  %s\n      %v\n", description, err)
		failed = true
		return
	}
	fmt.Printf("ok    %s\n", description)
}

// Failed reports whether a check has failed.
func Failed() bool {
	return failed
}

// Eventually repeats a check, because the collector and the stores pass on
// what they received with a delay.
func Eventually(check func() error) error {
	var err error
	for range 45 {
		if err = check(); err == nil {
			return nil
		}
		time.Sleep(2 * time.Second)
	}
	return err
}

func Get(config *tls.Config, address string, query url.Values) (int, string, error) {
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: config}, Timeout: timeout}
	if query != nil {
		address += "?" + query.Encode()
	}
	response, err := client.Get(address)
	if err != nil {
		return 0, "", err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	return response.StatusCode, string(body), err
}

// Read gets a path of a store with the service certificate.
func Read(id *identity.Identity, server, port, path string, query url.Values) (string, error) {
	status, body, err := Get(id.Client(server), "https://"+server+":"+port+path, query)
	if err != nil {
		return "", err
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("%s answered the status %d: %.200s", server, status, body)
	}
	return body, nil
}

// Stored queries Prometheus and returns the value of the single series that
// the query selects.
func Stored(id *identity.Identity, query string) (string, error) {
	body, err := Read(id, prometheus, "9090", "/api/v1/query", url.Values{"query": {query}})
	if err != nil {
		return "", err
	}
	var answer struct {
		Data struct {
			Result []struct {
				Value [2]any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		return "", err
	}
	if len(answer.Data.Result) != 1 {
		return "", fmt.Errorf("%s selects %d series, want one", query, len(answer.Data.Result))
	}
	return fmt.Sprint(answer.Data.Result[0].Value[1]), nil
}

// Lines reads the lines that the pods with a matching name have written.
func Lines(id *identity.Identity, pods string) ([]string, error) {
	body, err := Read(id, loki, "3100", "/loki/api/v1/query_range", url.Values{
		"query": {fmt.Sprintf(`{k8s_namespace_name="kontor", k8s_pod_name=~%q}`, pods)}, "limit": {"5000"},
	})
	if err != nil {
		return nil, err
	}
	var answer struct {
		Data struct {
			Result []struct {
				Values [][2]string `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		return nil, err
	}
	var lines []string
	for _, stream := range answer.Data.Result {
		for _, value := range stream.Values {
			lines = append(lines, value[1])
		}
	}
	return lines, nil
}

// Span is a span of a trace as Jaeger returns it. An attribute has the text
// of its value. Resource holds the attributes of the process.
type Span struct {
	Name       string
	ID         string
	Parent     string
	Attributes map[string]string
	Resource   map[string]string
}

type attributes []struct {
	Key   string         `json:"key"`
	Value map[string]any `json:"value"`
}

func (a attributes) texts() map[string]string {
	texts := map[string]string{}
	for _, attribute := range a {
		for _, value := range attribute.Value {
			texts[attribute.Key] = fmt.Sprint(value)
		}
	}
	return texts
}

// Trace reads the spans of a trace from Jaeger.
func Trace(id *identity.Identity, trace string) ([]Span, error) {
	body, err := Read(id, jaeger, "16686", "/api/v3/traces/"+trace, nil)
	if err != nil {
		return nil, err
	}
	var answer struct {
		Result struct {
			ResourceSpans []struct {
				Resource struct {
					Attributes attributes `json:"attributes"`
				} `json:"resource"`
				ScopeSpans []struct {
					Spans []struct {
						Name       string     `json:"name"`
						ID         string     `json:"spanId"`
						Parent     string     `json:"parentSpanId"`
						Attributes attributes `json:"attributes"`
					} `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"resourceSpans"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		return nil, err
	}
	var spans []Span
	for _, resource := range answer.Result.ResourceSpans {
		for _, scope := range resource.ScopeSpans {
			for _, read := range scope.Spans {
				spans = append(spans, Span{
					Name: read.Name, ID: read.ID, Parent: read.Parent,
					Attributes: read.Attributes.texts(), Resource: resource.Resource.Attributes.texts(),
				})
			}
		}
	}
	return spans, nil
}
