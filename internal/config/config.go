// Package config loads the runtime configuration from the process environment.
// All settings come from environment variables -- secrets never appear in code.
package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	PygeoapiURL      string
	PygeoapiPageSize int

	MongoURI string
	MongoDB  string

	HTTPTimeout time.Duration
	RunTimeout  time.Duration
}

// Load reads configuration from the environment. Missing required keys produce
// an error so the service fails fast instead of silently syncing nothing.
func Load() (*Config, error) {
	c := &Config{
		PygeoapiURL:      os.Getenv("PYGEOAPI_URL"),
		PygeoapiPageSize: envInt("PYGEOAPI_PAGE_SIZE", 1000),
		MongoURI:         os.Getenv("MONGODB_URI"),
		MongoDB:          envDefault("MONGODB_DB", "geodb01"),
		HTTPTimeout:      time.Duration(envInt("HTTP_TIMEOUT_SECONDS", 60)) * time.Second,
		RunTimeout:       time.Duration(envInt("RUN_TIMEOUT_SECONDS", 1800)) * time.Second,
	}
	if c.PygeoapiURL == "" {
		return nil, fmt.Errorf("PYGEOAPI_URL is required")
	}
	if c.MongoURI == "" {
		return nil, fmt.Errorf("MONGODB_URI is required")
	}
	// If MONGODB_PEM is set and the URI doesn't already carry a
	// tlsCertificateKeyFile parameter, weave it in so the user can keep using
	// the same separate-URI-and-PEM convention they have in .Renviron without
	// hand-editing the URI.
	if pem := os.Getenv("MONGODB_PEM"); pem != "" &&
		!strings.Contains(c.MongoURI, "tlsCertificateKeyFile=") {
		var sep string
		if strings.Contains(c.MongoURI, "?") {
			sep = "&"
		} else {
			sep = "?"
		}
		c.MongoURI = c.MongoURI + sep +
			"tls=true&tlsCertificateKeyFile=" + url.QueryEscape(pem)
	}
	return c, nil
}

func envDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
