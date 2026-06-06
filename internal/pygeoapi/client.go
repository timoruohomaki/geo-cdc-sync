// Package pygeoapi is a minimal OGC API Features client. It pages through a
// collection's /items endpoint with an optional datetime filter and yields each
// GeoJSON feature to a callback. The client never holds an entire collection in
// memory -- features stream straight to the consumer (MongoDB upsert).
package pygeoapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

type Client struct {
	BaseURL  string
	PageSize int
	HTTP     *http.Client
}

func New(baseURL string, pageSize int, timeout time.Duration) *Client {
	if pageSize <= 0 {
		pageSize = 1000
	}
	return &Client{
		BaseURL:  baseURL,
		PageSize: pageSize,
		HTTP:     &http.Client{Timeout: timeout},
	}
}

// Feature is a thin GeoJSON Feature wrapper. The properties bag is kept opaque
// so collection-specific attributes ride through to MongoDB without per-field
// marshalling here.
type Feature struct {
	Type       string                 `json:"type"`
	ID         any                    `json:"id"`
	Geometry   map[string]any         `json:"geometry"`
	Properties map[string]any         `json:"properties"`
	Links      []map[string]any       `json:"links,omitempty"`
	Bbox       []float64              `json:"bbox,omitempty"`
	Extra      map[string]any         `json:"-"`
}

type featureCollection struct {
	Features      []Feature `json:"features"`
	NumberMatched int64     `json:"numberMatched"`
	NumberReturned int64    `json:"numberReturned"`
}

// Stream pages through /collections/{collection}/items, calling fn for each
// feature in receive order. Returns the total number of features streamed.
// If `since` is non-empty it is passed as the OGC API Features ?datetime=
// parameter (e.g. "2026-06-05T00:00:00Z/.." to request only newer features).
func (c *Client) Stream(ctx context.Context, collection, since string, fn func(Feature) error) (int64, error) {
	var offset int64
	var total int64

	for {
		u, err := url.Parse(c.BaseURL)
		if err != nil {
			return total, fmt.Errorf("invalid PYGEOAPI_URL: %w", err)
		}
		u.Path = joinPath(u.Path, "collections", collection, "items")
		q := u.Query()
		q.Set("f", "json")
		q.Set("limit", strconv.Itoa(c.PageSize))
		q.Set("offset", strconv.FormatInt(offset, 10))
		if since != "" {
			q.Set("datetime", since)
		}
		u.RawQuery = q.Encode()

		fc, err := c.fetchPage(ctx, u.String())
		if err != nil {
			return total, fmt.Errorf("collection %s page offset=%d: %w", collection, offset, err)
		}
		if len(fc.Features) == 0 {
			return total, nil
		}
		for i := range fc.Features {
			if err := fn(fc.Features[i]); err != nil {
				return total, fmt.Errorf("collection %s feature handler: %w", collection, err)
			}
			total++
		}
		// Last page: pygeoapi returned fewer rows than asked for.
		if int64(len(fc.Features)) < int64(c.PageSize) {
			return total, nil
		}
		offset += int64(len(fc.Features))
	}
}

func (c *Client) fetchPage(ctx context.Context, fullURL string) (*featureCollection, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("HTTP %d from %s", resp.StatusCode, fullURL)
	}
	var fc featureCollection
	if err := json.NewDecoder(resp.Body).Decode(&fc); err != nil {
		return nil, fmt.Errorf("decode page: %w", err)
	}
	return &fc, nil
}

// joinPath glues path segments together without doubling slashes -- net/url's
// Path field doesn't sanitise, and pygeoapi base URLs sometimes carry a trailing
// "/geo".
func joinPath(base string, segs ...string) string {
	out := base
	for _, s := range segs {
		if out == "" || out == "/" {
			out = "/" + s
			continue
		}
		if out[len(out)-1] == '/' {
			out += s
		} else {
			out += "/" + s
		}
	}
	return out
}
