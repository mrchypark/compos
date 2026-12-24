package main

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/operator"
)

const managedApproval = "COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA"

// Local embedded Rhiza is the default when no Rhiza configuration is present.
// Leave peer identities, PVC files and provider settings to the SDK.
func storageConfig() (*rhiza.Config, bool, error) {
	if _, retired := os.LookupEnv("COMPOS_SQLITE_PATH"); retired {
		return nil, false, errors.New("COMPOS_SQLITE_PATH is retired; use COMPOS_DATA_DIR or official RHIZA_* settings")
	}
	mode, explicit := os.LookupEnv("RHIZA_APP_MODE")
	uid, identity := os.LookupEnv("RHIZA_CLUSTER_UID")
	approval, approved := os.LookupEnv(managedApproval)
	if !explicit && identity {
		mode = "managed"
	}
	path, pvc := os.LookupEnv("RHIZA_PVC_CONFIG")
	if pvc && strings.TrimSpace(path) == "" {
		return nil, false, errors.New("empty RHIZA_PVC_CONFIG")
	}
	native := false
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		switch {
		case strings.HasPrefix(key, "COMPOS_RHIZA_"):
			return nil, false, fmt.Errorf("%s is retired; use RHIZA_APP_MODE and official RHIZA_* settings", key)
		case strings.HasPrefix(key, "RHIZA_"):
			native = true
			if key == operator.GenerationGuardEnv {
				version := os.Getenv(key)
				if mode != "managed" || (version != operator.AsyncVersion && version != operator.BeforeAckVersion) {
					return nil, false, errors.New("expected a managed Rhiza generation guard version")
				}
				continue
			}
			if key == "RHIZA_MEMBERS" {
				return nil, false, errors.New("use RHIZA_CLUSTER_MEMBERS, not RHIZA_MEMBERS")
			}
			if pvc && key != "RHIZA_APP_MODE" && key != "RHIZA_PVC_CONFIG" {
				return nil, false, fmt.Errorf("RHIZA_PVC_CONFIG conflicts with %s", key)
			}
			// The embedded operator injects cluster identity; storage and peers belong in its profile.
			if mode == "managed" && key != "RHIZA_APP_MODE" && key != "RHIZA_CLUSTER_UID" && key != "RHIZA_CLUSTER_NAME" {
				return nil, false, fmt.Errorf("managed Rhiza conflicts with %s", key)
			}
		}
	}
	if !native && !approved {
		return nil, false, nil
	}
	switch mode {
	case "managed":
		if strings.TrimSpace(uid) == "" {
			return nil, false, errors.New("managed Rhiza requires RHIZA_CLUSTER_UID")
		}
		if approval != "true" {
			return nil, false, errors.New("managed Rhiza is blocked; isolated experiments require " + managedApproval + "=true")
		}
	case "direct":
		if _, named := os.LookupEnv("RHIZA_CLUSTER_NAME"); identity || named || approved {
			return nil, false, errors.New("direct Rhiza conflicts with managed identity or experimental approval")
		}
	default:
		return nil, false, errors.New("missing or invalid RHIZA_APP_MODE: expected direct or managed")
	}
	if mode == "direct" && !pvc {
		if strings.TrimSpace(os.Getenv("RHIZA_DATA_DIR")) == "" {
			return nil, false, errors.New("direct Rhiza requires RHIZA_DATA_DIR or RHIZA_PVC_CONFIG")
		}
		// The App reads the environment again when opened.
		if d, set := os.LookupEnv("RHIZA_OBJSTORE_DURABILITY"); !set {
			if err := os.Setenv("RHIZA_OBJSTORE_DURABILITY", "async"); err != nil {
				return nil, false, err
			}
		} else if strings.TrimSpace(d) == "" {
			return nil, false, errors.New("empty RHIZA_OBJSTORE_DURABILITY")
		}
	}
	cfg, err := managedruntime.AppConfigFromEnvironment()
	if err != nil {
		return nil, false, fmt.Errorf("Rhiza configuration: %w", err)
	}
	if (cfg == nil) != (mode == "managed") {
		return nil, false, errors.New("Rhiza SDK selected an unexpected application mode")
	}
	if cfg != nil && strings.TrimSpace(cfg.DataDir) == "" {
		return nil, false, errors.New("direct Rhiza requires a data directory")
	}
	return cfg, mode == "managed", nil
}
