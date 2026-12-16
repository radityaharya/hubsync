package main

const defaultConfigPath = "/etc/hubsync/config.yaml"

// configPath resolves the config file path: --config flag, then the
// HUBSYNC_CONFIG environment variable, then /etc/hubsync/config.yaml.
func configPath(flag string, getenv func(string) string) string {
	if flag != "" {
		return flag
	}
	if v := getenv("HUBSYNC_CONFIG"); v != "" {
		return v
	}
	return defaultConfigPath
}
