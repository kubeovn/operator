package config

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

var (
	flagName      = regexp.MustCompile(`^--[A-Za-z0-9][A-Za-z0-9_.-]*$`)
	envName       = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	modulePattern = regexp.MustCompile(`^[A-Za-z0-9_.*?-]+=[0-9]+$`)
)

// Limit extensions to settings of the Go processes that have no typed
// equivalent. The Central and OVS entrypoints are shell scripts. Treat their
// options, generated endpoint variables and all other names as reserved.
func validateExtensions(component string, c object) error {
	prefix := root + "." + component + "."
	args, _ := c["extraArgs"].([]any)
	flags := map[string]bool{}
	for i, arg := range args {
		path := fmt.Sprintf("%sextraArgs[%d]", prefix, i)
		text := arg.(string)
		flag, value, ok := strings.Cut(text, "=")
		if !ok || !flagName.MatchString(flag) || strings.IndexFunc(text, unicode.IsControl) >= 0 {
			return fmt.Errorf("%s must be a --flag=value argument without control characters", path)
		}
		if flags[flag] {
			return fmt.Errorf("%s duplicates %s", path, flag)
		}
		flags[flag] = true
		if !supportedFlag(component, flag, value) {
			return fmt.Errorf("%s: unsupported or managed option %s or invalid value", path, flag)
		}
	}
	env, _ := c["extraEnv"].([]any)
	names := map[string]bool{}
	for i, item := range env {
		e := item.(object)
		path := fmt.Sprintf("%sextraEnv[%d]", prefix, i)
		name, _ := e["name"].(string)
		if !envName.MatchString(name) {
			return fmt.Errorf("%s.name must be a valid environment variable name", path)
		}
		if names[name] {
			return fmt.Errorf("%s.name duplicates %s", path, name)
		}
		names[name] = true
		v, ok := e["value"].(string)
		if !ok {
			return fmt.Errorf("%s.value is required", path)
		}
		if component == "central" || component == "ovsOvn" || name != "GOMAXPROCS" && name != "GOGC" {
			return fmt.Errorf("%s.name: unsupported or managed variable %s", path, name)
		}
		if name == "GOGC" && v == "off" {
			continue
		}
		if n, err := strconv.ParseUint(v, 10, 31); err != nil || name == "GOMAXPROCS" && n == 0 {
			return fmt.Errorf("%s.value is invalid for %s", path, name)
		}
	}
	return nil
}

func supportedFlag(component, flag, v string) bool {
	switch flag {
	case "--vmodule":
		if component == "central" || component == "ovsOvn" {
			return false
		}
		for pattern := range strings.SplitSeq(v, ",") {
			if !modulePattern.MatchString(pattern) {
				return false
			}
		}
		return true
	case "--enable-verbose-conn-check":
		return (component == "agent" || component == "pinger") && (v == "true" || v == "false")
	case "--cust-crd-retry-min-delay", "--cust-crd-retry-max-delay":
		_, err := strconv.ParseUint(v, 10, 31)
		return component == "controller" && err == nil
	default:
		return false
	}
}
